"""Controlled HTTP gateway for externally visible business operations."""
from __future__ import annotations

import hmac
import os
from typing import Any

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select, text

from app.db import SessionLocal
from app.models import Attempt, Operation, Task
from app.tool_registry import manifest_allows_tool, validate_tool_arguments


app = FastAPI(title="Production Agent Tool Gateway", version="1.0.0")


class GatewayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    operation_id: str = Field(min_length=36, max_length=36)
    attempt_id: str = Field(min_length=36, max_length=36)
    worker_id: str = Field(min_length=1, max_length=255)
    operation_fencing_token: int = Field(ge=1)
    tenant_id: str = Field(min_length=1, max_length=128)
    idempotency_key: str = Field(min_length=1, max_length=255)
    arguments: dict[str, Any]


def _require_worker_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.getenv("TOOL_GATEWAY_SHARED_TOKEN", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Tool Gateway credential is not configured")
    supplied = authorization or ""
    prefix = "Bearer "
    if not supplied.startswith(prefix) or not hmac.compare_digest(
        supplied[len(prefix) :], expected
    ):
        raise HTTPException(status_code=401, detail="Unauthorized")


def _authorize_request(
    tool_name: str,
    request: GatewayRequest,
    *,
    reconcile: bool,
    session_factory=SessionLocal,
) -> None:
    """Check DB authorization immediately before the gateway sends HTTP.

    The Task's status and immutable manifest authorize this tool. Execution
    authority comes only from the current Operation lease, Attempt and fence.
    """
    with session_factory.begin() as session:
        # Discover the parent without locking, then lock in the shared
        # Task -> Operation order used by workers and recovery.
        task_id = session.scalar(
            select(Operation.task_id).where(Operation.operation_id == request.operation_id)
        )
        if task_id is None:
            raise HTTPException(status_code=404, detail="Operation not found")
        task = session.scalar(
            select(Task).where(Task.task_id == task_id).with_for_update()
        )
        operation = session.scalar(
            select(Operation)
            .where(
                Operation.operation_id == request.operation_id,
                Operation.task_id == task_id,
            )
            .with_for_update()
        )
        if task is None or operation is None:
            raise HTTPException(status_code=404, detail="Operation not found")
        attempt = session.scalar(
            select(Attempt)
            .where(Attempt.attempt_id == request.attempt_id,
                   Attempt.operation_id == operation.operation_id)
            .with_for_update()
        )
        now = session.scalar(select(func.utc_timestamp()))

        if task.status != "RUNNING" or task.cancel_requested_at is not None:
            raise HTTPException(status_code=409, detail="Task does not authorize tool execution")
        if task.tenant_id != request.tenant_id:
            raise HTTPException(status_code=403, detail="Tenant does not match the Task")
        if operation.tool_name != tool_name or not manifest_allows_tool(task.manifest_json, tool_name):
            raise HTTPException(status_code=403, detail="Tool is not allowed by the locked manifest")
        if (
            operation.tenant_id != request.tenant_id
            or operation.idempotency_key != request.idempotency_key
            or operation.current_attempt_id != request.attempt_id
            or operation.lease_owner != request.worker_id
            or operation.fencing_token != request.operation_fencing_token
            or operation.lease_until is None
            or operation.lease_until <= now
        ):
            raise HTTPException(status_code=409, detail="Operation lease is stale or does not match")
        if attempt is None:
            raise HTTPException(status_code=409, detail="Attempt does not belong to the Operation")

        try:
            stored_arguments = validate_tool_arguments(tool_name, operation.arguments_json)
            supplied_arguments = validate_tool_arguments(tool_name, request.arguments)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail="Operation arguments violate the tool contract") from exc
        if stored_arguments != operation.arguments_json or supplied_arguments != stored_arguments:
            raise HTTPException(status_code=409, detail="Operation arguments changed")

        if reconcile:
            authorized = (
                operation.status == "RECONCILING"
                and attempt.status == "UNKNOWN"
                and attempt.operation_fencing_token < operation.fencing_token
            )
        else:
            authorized = (
                operation.status in {"DISPATCHED", "RUNNING"}
                and attempt.worker_id == request.worker_id
                and attempt.operation_fencing_token == operation.fencing_token
                and attempt.status in {"DISPATCHED", "RUNNING"}
            )
        if not authorized:
            raise HTTPException(status_code=409, detail="Attempt is not the active authorized attempt")


def _order_headers(request: GatewayRequest) -> dict[str, str]:
    token = os.getenv("ORDER_API_TOKEN", "")
    if not token:
        raise HTTPException(status_code=503, detail="Order API credential is not configured")
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Idempotency-Key": request.idempotency_key,
        "X-Operation-Id": request.operation_id,
        "X-Tenant-Id": request.tenant_id,
    }


def _order_service_request(
    method: str,
    path: str,
    *,
    request: GatewayRequest,
    json_body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    base_url = os.getenv("ORDER_SERVICE_BASE_URL", "http://order-service:8005").rstrip("/")
    try:
        with httpx.Client(
            timeout=float(os.getenv("ORDER_API_TIMEOUT_SECONDS", "15")),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            response = client.request(
                method,
                f"{base_url}{path}",
                headers=_order_headers(request),
                json=json_body,
            )
    except httpx.HTTPError as exc:
        # Let the Worker record this as an uncertain external result.
        raise HTTPException(status_code=502, detail="Order service request failed") from exc
    try:
        payload = response.json()
    except ValueError:
        payload = {"body": response.text[:4000]}
    return response.status_code, payload if isinstance(payload, dict) else {"value": payload}


@app.get("/health")
def health():
    with SessionLocal() as session:
        session.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post(
    "/v1/tools/{tool_name}/execute",
    dependencies=[Depends(_require_worker_token)],
)
def execute_tool(tool_name: str, request: GatewayRequest):
    if tool_name != "order.create":
        raise HTTPException(status_code=404, detail="Tool is not registered on this gateway")
    _authorize_request(tool_name, request, reconcile=False)
    try:
        canonical_arguments = validate_tool_arguments(tool_name, request.arguments)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid tool arguments") from exc
    status_code, payload = _order_service_request(
        "POST", "/orders", request=request, json_body=canonical_arguments
    )
    return _gateway_response(status_code, payload)


@app.post(
    "/v1/tools/{tool_name}/reconcile",
    dependencies=[Depends(_require_worker_token)],
)
def reconcile_tool(tool_name: str, request: GatewayRequest):
    if tool_name != "order.create":
        raise HTTPException(status_code=404, detail="Tool is not registered on this gateway")
    _authorize_request(tool_name, request, reconcile=True)
    from urllib.parse import quote

    status_code, payload = _order_service_request(
        "GET",
        f"/operations/{quote(request.idempotency_key, safe='')}",
        request=request,
    )
    absence = {
        "code": "ORDER_NOT_FOUND",
        "tenant_id": request.tenant_id,
        "idempotency_key": request.idempotency_key,
    }
    if status_code == 404 and payload.get("detail") == absence:
        # Do not expose a generic HTTP 404 that the Worker could mistake for
        # proof of absence. This marker is emitted only after the fixed order
        # service lookup completed successfully at its registered endpoint.
        return {
            "status": "NOT_FOUND",
            "source": "order_service",
            "operation_id": request.operation_id,
            "idempotency_key": request.idempotency_key,
            "reconcile_fencing_token": request.operation_fencing_token,
            "evidence": payload,
        }
    return _gateway_response(status_code, payload)


def _gateway_response(status_code: int, payload: dict[str, Any]):
    from fastapi.responses import JSONResponse

    return JSONResponse(status_code=status_code, content=payload)
