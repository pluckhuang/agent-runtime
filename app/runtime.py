"""One logical tool call owns one task and one operation, with many attempts."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.orm import Session

from app.models import Operation, OutboxEvent, Task


class IdempotencyConflict(ValueError):
    """An idempotency key was reused with different request content."""


@dataclass(frozen=True)
class OperationClaim:
    operation_id: str
    task_id: str
    tenant_id: str
    worker_id: str
    attempt_id: str
    attempt_no: int
    operation_fencing_token: int
    task_fencing_token: int
    lease_until: datetime
    tool_name: str
    arguments_json: dict[str, Any]
    idempotency_key: str
    dispatch_generation: int


def lock_call(
    session: Session,
    tenant_id: str,
    request_key: str,
    inputs: dict,
    manifest: dict,
) -> Task:
    """Serialize concurrent submissions on the unique request key, before locking the operation."""
    task_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"production-agent-runtime:{tenant_id}:{request_key}"))
    statement = insert(Task).values(
        task_id=task_id,
        tenant_id=tenant_id,
        request_key=request_key,
        input_json=inputs,
        manifest_json=manifest,
        status="RUNNING",
        fencing_token=1,
    )
    session.execute(statement.on_duplicate_key_update(task_id=Task.task_id))
    task = session.scalar(
        select(Task)
        .where(Task.tenant_id == tenant_id, Task.request_key == request_key)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if task is None:
        raise RuntimeError("Call not found after submission")
    return task


def create_operation(session: Session, task: Task, tool_name: str, arguments: dict) -> Operation:
    """Use the stable task identity for all attempts, including remote retries."""
    identity = f"{task.tenant_id}\x1f{task.task_id}"
    operation = Operation(
        tenant_id=task.tenant_id,
        task_id=task.task_id,
        tool_name=tool_name,
        arguments_json=arguments,
        idempotency_key="rt-" + hashlib.sha256(identity.encode()).hexdigest(),
        available_at=func.utc_timestamp(),
    )
    session.add(operation)
    session.flush()
    session.add(
        OutboxEvent(
            operation_id=operation.operation_id,
            generation=operation.dispatch_generation,
            available_at=func.utc_timestamp(),
        )
    )
    session.flush()
    return operation


def finish_call(task: Task, operation: Operation) -> None:
    """Apply a terminal result to the parent already locked by the worker."""
    if task.task_id != operation.task_id or operation.status not in {"SUCCEEDED", "FAILED"}:
        raise ValueError("Expected the terminal operation of this task")
    if task.status != "RUNNING" or task.cancel_requested_at is not None:
        return
    task.status = "COMPLETED" if operation.status == "SUCCEEDED" else "FAILED"
    task.result_json = operation.result_json if operation.status == "SUCCEEDED" else None
    task.error_json = operation.error_json if operation.status == "FAILED" else None
    task.state_version += 1
    task.updated_at = func.utc_timestamp()
