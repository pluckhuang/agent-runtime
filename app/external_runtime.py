"""Create and replay one tool call in a single database transaction."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db import server_now
from app.models import Operation, RuntimeOperationPolicy, Task, ToolRetryPolicy
from app.query_window import create_query_window, lock_policy
from app.remote_tools import lookup_tool_contract, validate_tool_input
from app.runtime import IdempotencyConflict, create_operation, lock_call


CALL_KEY_PREFIX = "external-tool-call:"


class UnknownToolError(ValueError):
    """No Worker registered this tool and version."""


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _request_key(idempotency_key: str) -> str:
    # Store a digest instead of exposing application keys in SQL indexes.
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    return f"{CALL_KEY_PREFIX}{digest}"


def create_external_tool_call(
    session: Session,
    *,
    idempotency_key: str,
    tool_name: str,
    contract_version: str,
    arguments: dict[str, Any],
    tenant_id: str = "default",
) -> dict[str, Any]:
    """Create or replay a durable tool Operation inside the caller's transaction.

    The caller must commit the surrounding transaction before returning to the
    client. Task, Operation, and Outbox are then committed atomically.
    """
    request_key = _request_key(idempotency_key)
    # Resolve only the requested contract. A replay cannot change tool or version.
    previous_manifest = session.scalar(
        select(Task.manifest_json).where(Task.tenant_id == tenant_id, Task.request_key == request_key)
    )
    manifest = {
        "execution_mode": "external_worker_tool",
        "tools": [{"tool_id": tool_name, "version": contract_version}],
    }
    if previous_manifest is not None and previous_manifest.get("tools") != manifest["tools"]:
        raise IdempotencyConflict("Idempotency-Key was already bound to a different tool or version")
    contract = lookup_tool_contract(
        session, tenant_id=tenant_id, tool_name=tool_name, version=contract_version
    )
    if contract is None:
        raise UnknownToolError(f"Tool is not registered: {tool_name}@{contract_version}")
    normalized_arguments = validate_tool_input(contract, arguments)
    retry_policy = session.get(ToolRetryPolicy, contract.contract_id)
    if retry_policy is not None:
        manifest["max_safe_retries"] = retry_policy.max_safe_retries

    task_input = {
        "idempotency_key_sha256": hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest(),
        "tool": tool_name,
        "arguments": normalized_arguments,
    }
    task = lock_call(session, tenant_id, request_key, task_input, manifest)
    if _canonical(task.input_json) != _canonical(task_input) or _canonical(task.manifest_json) != _canonical(
        manifest
    ):
        raise IdempotencyConflict("Idempotency-Key was already used with different call content")

    operation = session.scalar(select(Operation).where(Operation.task_id == task.task_id).with_for_update())
    if operation is None:
        operation = create_operation(session, task, tool_name, normalized_arguments)
        create_query_window(session, operation.operation_id)

    # A lazy read may still see a snapshot from before a concurrent submission.
    policy = lock_policy(session, operation.operation_id)
    return operation_view(session, task, operation, policy)


def operation_view(
    session: Session, task: Task, operation: Operation, policy: RuntimeOperationPolicy | None
) -> dict[str, Any]:
    """Public operation fields needed by an Agent to resume its own workflow."""
    checked_at = server_now(session)
    expired = policy is not None and policy.query_deadline_at <= checked_at
    automatic_query_stopped = policy is not None and policy.stopped_at is not None
    return {
        "operation_id": operation.operation_id,
        "task_id": operation.task_id,
        "tool": operation.tool_name,
        "version": task.manifest_json["tools"][0]["version"],
        "status": operation.status,
        "arguments": operation.arguments_json,
        "result": operation.result_json,
        "error": operation.error_json,
        "max_safe_retries": task.manifest_json.get("max_safe_retries", 0),
        "safe_retry_count": operation.dispatch_generation - 1,
        "attempt_count": operation.attempt_count,
        "dispatched_attempt_count": operation.dispatched_attempt_count,
        "reconcile_attempt_count": operation.reconcile_attempt_count,
        "query_deadline_at": policy.query_deadline_at.isoformat() if policy is not None else None,
        "query_window_source": policy.deadline_source if policy is not None else None,
        "query_window_expired": expired,
        "automatic_query_stopped": automatic_query_stopped,
        "query_window_checked_at": checked_at.isoformat(),
        "fencing_token": operation.fencing_token,
        "created_at": operation.created_at,
        "updated_at": operation.updated_at,
    }
