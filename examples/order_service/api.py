"""Asynchronous order acceptance and lookup by business number."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from sqlalchemy import select, text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from examples.order_service.db import SessionLocal, get_session, init_db
from examples.order_service.models import AsyncOrderRequest, utcnow
from examples.order_service.schemas import AsyncCreateOrderInput


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)


def _require_order_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.getenv("ORDER_API_TOKEN")
    if not expected:
        raise HTTPException(status_code=503, detail="Order service token is not configured")
    supplied = authorization or ""
    prefix = "Bearer "
    if not supplied.startswith(prefix) or not hmac.compare_digest(supplied[len(prefix) :], expected):
        raise HTTPException(status_code=401, detail="Unauthorized")


@app.get("/health")
def health(session: Session = Depends(get_session)):
    session.execute(text("SELECT 1"))
    return {"status": "ok"}


def _async_order_view(request: AsyncOrderRequest) -> dict[str, Any]:
    value: dict[str, Any] = {
        "business_order_number": request.business_order_number,
        "operation_id": request.operation_id,
        "status": request.status,
        "submission_count": request.submission_count,
    }
    if request.result_json is not None:
        value["result"] = request.result_json
    if request.error_json is not None:
        value["error"] = request.error_json
    return value


def _async_order_request_hash(tenant_id: str, operation_id: str, payload: AsyncCreateOrderInput) -> str:
    canonical = {
        "tenant_id": tenant_id,
        "operation_id": operation_id,
        "payload": payload.model_dump(mode="json"),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(encoded).hexdigest()


@app.post(
    "/async/orders",
    status_code=202,
    dependencies=[Depends(_require_order_token)],
)
def accept_async_order(
    payload: AsyncCreateOrderInput,
    operation_id: Annotated[UUID, Header(alias="X-Operation-Id")],
    tenant_id: Annotated[str, Header(alias="X-Tenant-Id", min_length=1, max_length=128)] = "default",
):
    """Persist an order request and return before the order is created.

    The caller supplies a business order number before sending. It is the
    lookup reference used after a timeout; this endpoint does not require an
    Idempotency-Key header.
    """
    operation_id_text = str(operation_id)
    payload_json = payload.model_dump(mode="json")
    request_hash = _async_order_request_hash(tenant_id, operation_id_text, payload)
    values = {
        "request_id": str(uuid4()),
        "tenant_id": tenant_id,
        "business_order_number": payload.business_order_number,
        "operation_id": operation_id_text,
        "order_id": str(uuid4()),
        "request_hash": request_hash,
        "request_json": payload_json,
        "status": "PENDING",
        "submission_count": 1,
        "available_at": utcnow()
        + timedelta(seconds=float(os.getenv("ORDER_PROCESSING_DELAY_SECONDS", "0.5"))),
        "created_at": utcnow(),
        "updated_at": utcnow(),
    }
    with SessionLocal.begin() as session:
        insert = mysql_insert(AsyncOrderRequest).values(**values)
        insert = insert.on_duplicate_key_update(submission_count=AsyncOrderRequest.submission_count + 1)
        session.execute(insert)
        request = session.scalar(
            select(AsyncOrderRequest)
            .where(
                AsyncOrderRequest.tenant_id == tenant_id,
                AsyncOrderRequest.business_order_number == payload.business_order_number,
            )
            .with_for_update()
        )
        if request is None:
            raise HTTPException(status_code=500, detail="Could not persist order request")
        if request.request_hash != request_hash or request.operation_id != operation_id_text:
            raise HTTPException(
                status_code=409,
                detail="Business order number is already bound to a different request",
            )
        response = _async_order_view(request)
    return response


@app.get(
    "/async/orders/by-number",
    dependencies=[Depends(_require_order_token)],
)
def query_async_order(
    business_order_number: Annotated[str, Query(min_length=1, max_length=200)],
    tenant_id: Annotated[str, Header(alias="X-Tenant-Id", min_length=1, max_length=128)] = "default",
    session: Session = Depends(get_session),
):
    request = session.scalar(
        select(AsyncOrderRequest).where(
            AsyncOrderRequest.tenant_id == tenant_id,
            AsyncOrderRequest.business_order_number == business_order_number,
        )
    )
    if request is None:
        raise HTTPException(status_code=404, detail="Order request not found yet")
    return _async_order_view(request)
