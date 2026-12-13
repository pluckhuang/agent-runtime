"""Create and replay one tool call in a single database transaction."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db import server_now
from app.models import Operation, RuntimeOperationPolicy, RuntimeToolContract, Task
from app.query_window import create_query_window, lock_policy
from app.remote_tools import lookup_tool_contract, validate_tool_input
from app.runtime import IdempotencyConflict, create_operation, lock_call
from app.tool_registry import (
    get_tool_definition,
    validate_tool_arguments,
)


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _manifest(
    tool_name: str,
    contract_version: str,
    *,
    worker_owned: bool,
) -> dict[str, Any]:
    """Pin this Task to one immutable tool version and execution owner."""
    return {
        "execution_mode": "external_worker_tool" if worker_owned else "external_tool",
        "tools": [{"tool_id": tool_name, "version": contract_version}],
    }


def _request_key(idempotency_key: str) -> str:
    # Task.request_key is limited to 255 characters. Hashing also keeps user
    # supplied keys out of SQL indexes while input_json preserves exact identity.
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    return f"external-tool-call:{digest}"


def create_external_tool_call(
    session: Session,
    *,
    idempotency_key: str,
    tool_name: str,
    contract_version: str | None = None,
    arguments: dict[str, Any],
    tenant_id: str = "default",
) -> dict[str, Any]:
    """Create or replay a durable tool Operation inside the caller's transaction.

    The caller must commit the surrounding transaction before returning to the
    client. Task, Operation, and Outbox are then committed atomically.
    """
    request_key = _request_key(idempotency_key)
    previous_task = session.scalar(
        select(Task).where(Task.tenant_id == tenant_id, Task.request_key == request_key)
    )
    pinned_version = None
    pinned_mode = None
    if previous_task is not None:
        previous_tools = (previous_task.manifest_json or {}).get("tools") or []
        if len(previous_tools) != 1 or not isinstance(previous_tools[0], dict):
            raise IdempotencyConflict("existing idempotency key has an invalid tool manifest")
        previous_tool = previous_tools[0].get("tool_id")
        if previous_tool != tool_name:
            raise IdempotencyConflict("Idempotency-Key was already used for a different tool")
        pinned_version = previous_tools[0].get("version")
        if contract_version is not None and contract_version != pinned_version:
            raise IdempotencyConflict("Idempotency-Key was already bound to a different tool version")
        pinned_mode = (previous_task.manifest_json or {}).get("execution_mode")

    requested_version = contract_version or pinned_version
    if requested_version is None:
        registered_versions = session.scalars(
            select(RuntimeToolContract.contract_version).where(
                RuntimeToolContract.tenant_id == tenant_id,
                RuntimeToolContract.tool_name == tool_name,
            )
        ).all()
        if len(registered_versions) > 1:
            raise ValueError("tool version is required when more than one immutable version is registered")
        if registered_versions:
            requested_version = registered_versions[0]
    contract = None
    if pinned_mode == "external_worker_tool" or pinned_mode is None:
        contract = lookup_tool_contract(
            session,
            tenant_id=tenant_id,
            tool_name=tool_name,
            version=requested_version,
        )

    if contract is not None:
        normalized_arguments = validate_tool_input(contract, arguments)
        selected_version = contract.contract_version
        worker_owned = True
    else:
        definition = get_tool_definition(tool_name)
        if requested_version is not None and requested_version != definition.contract_version:
            raise ValueError("requested built-in tool contract version does not match")
        normalized_arguments = validate_tool_arguments(tool_name, arguments)
        selected_version = definition.contract_version
        worker_owned = False

    manifest = _manifest(tool_name, selected_version, worker_owned=worker_owned)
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
        if worker_owned:
            create_query_window(session, operation.operation_id)

    # A lazy read may still see a snapshot from before a concurrent submission.
    policy = lock_policy(session, operation.operation_id) if worker_owned else None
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
