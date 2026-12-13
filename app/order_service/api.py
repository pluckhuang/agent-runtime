"""Independent HTTP order service with database-enforced idempotent creation."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from sqlalchemy import select, text
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session, selectinload

from app.order_service.db import SessionLocal, get_session, init_db
from app.order_service.models import AsyncOrderRequest, IdempotencyRecord, Order, OrderItem, utcnow
from app.order_service.schemas import AsyncCreateOrderInput, CreateOrderInput
from app.order_service.serialization import order_response as _order_response


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Order Service", version="1.0.0", lifespan=lifespan)


def _require_gateway_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.getenv("ORDER_API_TOKEN")
    if not expected:
        return
    supplied = authorization or ""
    prefix = "Bearer "
    if not supplied.startswith(prefix) or not hmac.compare_digest(supplied[len(prefix) :], expected):
        raise HTTPException(status_code=401, detail="Unauthorized")


def _request_hash(tenant_id: str, operation_id: str, payload: CreateOrderInput) -> str:
    # The hash binds both the logical operation and the normalized business
    # parameters. Pydantic has already trimmed identifiers and normalized currency.
    canonical = {
        "tenant_id": tenant_id,
        "operation_id": operation_id,
        "payload": payload.model_dump(mode="json"),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def _existing_record(session: Session, tenant_id: str, idempotency_key: str) -> IdempotencyRecord | None:
    return session.scalar(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.tenant_id == tenant_id,
            IdempotencyRecord.idempotency_key == idempotency_key,
        )
        .options(selectinload(IdempotencyRecord.order).selectinload(Order.items))
    )


def _resolve_duplicate(
    tenant_id: str,
    operation_id: str,
    idempotency_key: str,
    request_hash: str,
) -> tuple[dict[str, Any], bool]:
    """Resolve a concurrent insert that lost on a database unique key."""
    with SessionLocal() as session:
        existing = _existing_record(session, tenant_id, idempotency_key)
        if existing is not None:
            if existing.request_hash != request_hash:
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency-Key is already bound to a different operation or request",
                )
            return dict(existing.result_json), True
        operation_record = session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.tenant_id == tenant_id,
                IdempotencyRecord.operation_id == operation_id,
            )
        )
        if operation_record is not None:
            raise HTTPException(status_code=409, detail="Operation ID is already bound to another order")
    # The integrity error was not an idempotency race. Let the caller receive a
    # generic server error instead of claiming a replay succeeded.
    raise HTTPException(status_code=500, detail="Could not commit order")


def _create_idempotent_order_once(
    *,
    tenant_id: str,
    operation_id: str,
    idempotency_key: str,
    payload: CreateOrderInput,
) -> tuple[dict[str, Any], bool]:
    request_hash = _request_hash(tenant_id, operation_id, payload)
    try:
        with SessionLocal.begin() as session:
            existing = _existing_record(session, tenant_id, idempotency_key)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise HTTPException(
                        status_code=409,
                        detail="Idempotency-Key is already bound to a different operation or request",
                    )
                return dict(existing.result_json), True

            operation_record = session.scalar(
                select(IdempotencyRecord).where(
                    IdempotencyRecord.tenant_id == tenant_id,
                    IdempotencyRecord.operation_id == operation_id,
                )
            )
            if operation_record is not None:
                raise HTTPException(status_code=409, detail="Operation ID is already bound to another order")

            line_totals = [line.quantity * line.unit_price_minor for line in payload.items]
            total_minor = sum(line_totals)
            if total_minor > 9_000_000_000_000_000_000:
                raise HTTPException(status_code=422, detail="Order total is too large")

            order = Order(
                order_id=str(uuid4()),
                tenant_id=tenant_id,
                operation_id=operation_id,
                customer_id=payload.customer_id,
                currency=payload.currency,
                total_minor=total_minor,
                status="CREATED",
                created_at=utcnow(),
                items=[
                    OrderItem(
                        line_no=index,
                        sku=line.sku,
                        quantity=line.quantity,
                        unit_price_minor=line.unit_price_minor,
                        line_total_minor=line_totals[index - 1],
                    )
                    for index, line in enumerate(payload.items, start=1)
                ],
            )
            session.add(order)
            session.flush()
            result = _order_response(order)
            session.add(
                IdempotencyRecord(
                    tenant_id=tenant_id,
                    idempotency_key=idempotency_key,
                    operation_id=operation_id,
                    request_hash=request_hash,
                    order_id=order.order_id,
                    result_json=result,
                )
            )
            session.flush()
        return result, False
    except IntegrityError:
        # The order and its idempotency row are in one transaction, so a losing
        # duplicate never leaves an orphan order. Re-read the winner after the
        # failed transaction has rolled back.
        return _resolve_duplicate(tenant_id, operation_id, idempotency_key, request_hash)


def create_idempotent_order(*, tenant_id: str, operation_id: str, idempotency_key: str, payload: CreateOrderInput) -> tuple[dict[str, Any], bool]:
    # InnoDB can abort a transaction on deadlock or lock timeout even when
    # inserts target unique keys. Retry only after the failed local transaction
    # has rolled back, using the exact same immutable request identity.
    for attempt in range(4):
        try:
            return _create_idempotent_order_once(tenant_id=tenant_id, operation_id=operation_id,
                                                 idempotency_key=idempotency_key, payload=payload)
        except OperationalError as exc:
            code = exc.orig.args[0] if getattr(exc, "orig", None) and exc.orig.args else None
            if code not in (1205, 1213) or attempt == 3:
                raise
            time.sleep(0.025 * (2 ** attempt))
    raise RuntimeError("unreachable")


@app.get("/health")
def health(session: Session = Depends(get_session)):
    session.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post("/orders", dependencies=[Depends(_require_gateway_token)])
def create_order(
    payload: CreateOrderInput,
    response: Response,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
    operation_id: Annotated[UUID, Header(alias="X-Operation-Id")],
    tenant_id: Annotated[str, Header(alias="X-Tenant-Id", min_length=1, max_length=128)] = "default",
):
    result, replayed = create_idempotent_order(
        tenant_id=tenant_id,
        operation_id=str(operation_id),
        idempotency_key=idempotency_key,
        payload=payload,
    )
    response.status_code = 200 if replayed else 201
    response.headers["Idempotency-Replayed"] = "true" if replayed else "false"
    return result


@app.get("/orders/{order_id}", dependencies=[Depends(_require_gateway_token)])
def read_order(
    order_id: str,
    tenant_id: Annotated[str, Header(alias="X-Tenant-Id", min_length=1, max_length=128)] = "default",
    session: Session = Depends(get_session),
):
    order = session.scalar(
        select(Order)
        .where(Order.order_id == order_id, Order.tenant_id == tenant_id)
        .options(selectinload(Order.items))
    )
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return _order_response(order)


@app.get("/operations/{idempotency_key}", dependencies=[Depends(_require_gateway_token)])
def reconcile_operation(
    idempotency_key: str,
    tenant_id: Annotated[str, Header(alias="X-Tenant-Id", min_length=1, max_length=128)] = "default",
    session: Session = Depends(get_session),
):
    # This is a lookup against the durable idempotency row committed atomically
    # with the order. A 404 is only an observation; safe retries still rely on
    # the same key + operation + payload being enforced by POST /orders.
    record = session.scalar(
        select(IdempotencyRecord)
        .where(
            IdempotencyRecord.tenant_id == tenant_id,
            IdempotencyRecord.idempotency_key == idempotency_key,
        )
    )
    if record is None:
        raise HTTPException(
            status_code=404,
            detail={"code": "ORDER_NOT_FOUND", "tenant_id": tenant_id, "idempotency_key": idempotency_key},
        )
    return {"status": "SUCCEEDED", "result": record.result_json}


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


def _async_order_request_hash(
    tenant_id: str, operation_id: str, payload: AsyncCreateOrderInput
) -> str:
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
    dependencies=[Depends(_require_gateway_token)],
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
        "available_at": utcnow() + timedelta(seconds=float(os.getenv("ORDER_PROCESSING_DELAY_SECONDS", "0.5"))),
        "created_at": utcnow(),
        "updated_at": utcnow(),
    }
    with SessionLocal.begin() as session:
        insert = mysql_insert(AsyncOrderRequest).values(**values)
        insert = insert.on_duplicate_key_update(
            submission_count=AsyncOrderRequest.submission_count + 1
        )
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
    dependencies=[Depends(_require_gateway_token)],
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
