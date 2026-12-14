"""HTTP API for external Agents to submit and inspect durable tool calls."""

from __future__ import annotations

import random
import time
from typing import Any

from anyio import from_thread
from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from app.db import SessionLocal
from app.external_runtime import (
    CALL_KEY_PREFIX,
    UnknownToolError,
    create_external_tool_call,
    operation_view,
)
from app.models import Operation, RuntimeOperationPolicy, Task
from app.runtime import IdempotencyConflict

router = APIRouter(prefix="/v2/tool-calls", tags=["external tool calls"])
MAX_TRANSACTION_ATTEMPTS = 5


def _mysql_lock_error_code(error: OperationalError) -> int | None:
    """Return a known MySQL lock error code, without classifying disconnects."""
    pending: list[Any] = [error]
    visited: set[int] = set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in visited:
            continue
        visited.add(id(current))
        original = getattr(current, "orig", current)
        code = getattr(original, "errno", None)
        if code is None and getattr(original, "args", None):
            code = original.args[0]
        try:
            numeric_code = int(code) if code is not None else None
        except (TypeError, ValueError):
            numeric_code = None
        if numeric_code in {1205, 1213}:
            return numeric_code
        pending.extend((getattr(current, "__cause__", None), getattr(current, "__context__", None)))
    return None


def _submit_with_transaction_retry(
    *,
    idempotency_key: str,
    tool_name: str,
    contract_version: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    """Retry only transactions MySQL explicitly reports as rolled back.

    MySQL error 1213 aborts the deadlock victim transaction. For 1205, the
    whole SQLAlchemy transaction is explicitly rolled back before replay. Other
    connection or commit errors can have an unknown commit outcome and are
    surfaced to the caller without an automatic retry.
    """
    for attempt_number in range(MAX_TRANSACTION_ATTEMPTS):
        session = SessionLocal()
        try:
            with session.begin():
                result = create_external_tool_call(
                    session,
                    idempotency_key=idempotency_key,
                    tool_name=tool_name,
                    contract_version=contract_version,
                    arguments=arguments,
                )
            return result
        except OperationalError as exc:
            session.rollback()
            error_code = _mysql_lock_error_code(exc)
            retryable = error_code in {1205, 1213}
            if not retryable or attempt_number + 1 >= MAX_TRANSACTION_ATTEMPTS:
                raise
            max_delay = min(0.5, 0.025 * (2**attempt_number))
            # Release the connection before the jittered backoff.
            session.close()
            time.sleep(random.uniform(max_delay / 2, max_delay * 1.5))
        finally:
            session.close()
    raise RuntimeError("unreachable transaction retry state")


class ToolCallRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tool: str = Field(min_length=1, max_length=128)
    version: str = Field(min_length=1, max_length=64)
    arguments: dict[str, Any]


@router.post("", status_code=202)
def submit_tool_call(
    request: ToolCallRequest,
    http: Request,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=255),
):
    if not idempotency_key.strip():
        raise HTTPException(status_code=422, detail="Idempotency-Key cannot be blank")
    try:
        result = _submit_with_transaction_retry(
            idempotency_key=idempotency_key,
            tool_name=request.tool,
            contract_version=request.version,
            arguments=request.arguments,
        )
    except UnknownToolError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except IdempotencyConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    # The transaction has committed. A missed hint is safe: the publisher
    # independently checks the durable Outbox once per second.
    ready = getattr(http.app.state, "outbox_ready", None)
    if ready is not None and result["status"] == "PENDING":
        from_thread.run_sync(ready.set)
    return result


@router.get("/{operation_id}")
def get_tool_call(operation_id: str):
    with SessionLocal() as session:
        row = session.execute(
            select(Task, Operation, RuntimeOperationPolicy)
            .select_from(Operation)
            .join(Task, Task.task_id == Operation.task_id)
            .outerjoin(RuntimeOperationPolicy, RuntimeOperationPolicy.operation_id == Operation.operation_id)
            .where(Operation.operation_id == operation_id, Operation.tenant_id == "default")
        ).one_or_none()
        if row is None:
            raise HTTPException(status_code=404, detail="Tool call not found")
        task, operation, policy = row
        # Read stored tool calls independently of live registrations. Retiring
        # a tool must not hide a completed receipt or make it executable again.
        tools = (task.manifest_json or {}).get("tools")
        if (
            not task.request_key.startswith(CALL_KEY_PREFIX)
            or not isinstance(tools, list)
            or len(tools) != 1
            or not isinstance(tools[0], dict)
            or tools[0].get("tool_id") != operation.tool_name
            or not isinstance(tools[0].get("version"), str)
        ):
            raise HTTPException(status_code=404, detail="Tool call not found")
        return operation_view(session, task, operation, policy)
