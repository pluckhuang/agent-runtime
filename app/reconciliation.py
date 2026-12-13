"""Reconcile built-in tools. The external lookup runs outside MySQL locks."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Callable

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.db import seconds_from_now, server_now
from app.models import Attempt, Operation, OutboxEvent, Task
from app.runtime import finish_call
from app.tool_adapters import ToolCallContext
from app.tool_registry import (
    get_tool_definition,
    manifest_allows_tool,
    order_create_result_matches,
)


def reconcile_operation(
    session_factory: sessionmaker,
    operation_id: str,
    worker_id: str,
    lease_seconds: int,
    lookup: Callable[[ToolCallContext], tuple[int, dict[str, Any]]],
) -> str:
    with session_factory.begin() as session:
        claim = _reserve(session, operation_id, worker_id, lease_seconds)
    if claim is None:
        return "UNKNOWN"

    try:
        status_code, payload = lookup(claim)
        error = None
    except Exception as exc:
        status_code, payload = None, None
        error = {"class": type(exc).__name__, "message": str(exc)[:1000]}

    with session_factory.begin() as session:
        return _persist(session, claim, status_code, payload, error)


def _reserve(
    session: Session, operation_id: str, worker_id: str, lease_seconds: int
) -> ToolCallContext | None:
    operation = session.scalar(
        select(Operation).where(Operation.operation_id == operation_id).with_for_update()
    )
    now = server_now(session)
    if (
        operation is None
        or operation.status != "UNKNOWN"
        or (operation.reconcile_after is not None and operation.reconcile_after > now)
    ):
        return None
    task = session.get(Task, operation.task_id)
    if task is not None and (task.manifest_json or {}).get("execution_mode") != "external_tool":
        return None
    operation.status = "RECONCILING"
    operation.lease_owner = worker_id
    operation.lease_until = seconds_from_now(lease_seconds)
    operation.fencing_token += 1
    operation.reconcile_attempt_count += 1
    operation.state_version += 1
    session.flush()
    attempt = session.get(Attempt, operation.current_attempt_id) if operation.current_attempt_id else None
    if attempt is None or task is None:
        raise RuntimeError("UNKNOWN operation is missing its current Attempt or Task")
    return ToolCallContext(
        tool_name=operation.tool_name,
        operation_id=operation.operation_id,
        task_id=task.task_id,
        tenant_id=operation.tenant_id,
        attempt_id=attempt.attempt_id,
        worker_id=worker_id,
        operation_fencing_token=operation.fencing_token,
        task_fencing_token=attempt.task_fencing_token,
        idempotency_key=operation.idempotency_key,
        arguments=dict(operation.arguments_json),
    )


def _persist(
    session: Session,
    claim: ToolCallContext,
    status_code: int | None,
    payload: dict[str, Any] | None,
    error: dict[str, str] | None,
) -> str:
    task = session.scalar(select(Task).where(Task.task_id == claim.task_id).with_for_update())
    operation = session.scalar(
        select(Operation).where(Operation.operation_id == claim.operation_id).with_for_update()
    )
    now = server_now(session)
    if (
        task is None
        or operation is None
        or not (
            operation.status == "RECONCILING"
            and operation.lease_owner == claim.worker_id
            and operation.fencing_token == claim.operation_fencing_token
            and operation.lease_until is not None
            and operation.lease_until > now
            and operation.current_attempt_id == claim.attempt_id
        )
    ):
        return operation.status if operation else "UNKNOWN"
    confirmed_result = payload.get("result") if isinstance(payload, dict) else None
    if operation.tool_name == "order.create":
        success_evidence = (
            status_code == 200
            and isinstance(payload, dict)
            and payload.get("status") == "SUCCEEDED"
            and order_create_result_matches(
                operation.operation_id,
                operation.arguments_json,
                confirmed_result,
            )
        )
    else:
        success_evidence = (
            status_code is not None
            and 200 <= status_code < 300
            and bool(payload)
            and payload.get("status") == "SUCCEEDED"
        )
    if success_evidence:
        operation.status = "SUCCEEDED"
        operation.result_json = payload.get("result", payload)
        operation.error_json = None
        operation.lease_owner = None
        operation.lease_until = None
        operation.reconcile_after = None
        operation.state_version += 1
        attempt = session.get(Attempt, claim.attempt_id)
        if attempt is not None:
            # Preserve the original attempt's UNKNOWN outcome; the
            # separate evidence explains how the Operation was resolved.
            attempt.response_status = status_code
            attempt.response_json = payload
            attempt.error_json = {
                "class": "RECONCILED_SUCCEEDED",
                "original_attempt_status": "UNKNOWN",
                "reconciliation_evidence": payload,
            }
        session.flush()
        finish_call(task, operation)
        return "SUCCEEDED"

    # The order API commits its permanent idempotency key and complete
    # order in one InnoDB transaction. An authenticated NOT_FOUND permits
    # a bounded same-key retry only for this pinned registry contract.
    definition = get_tool_definition(operation.tool_name)
    absence_evidence = bool(
        status_code == 200
        and payload
        and payload.get("status") == "NOT_FOUND"
        and payload.get("source") == "order_service"
        and payload.get("operation_id") == operation.operation_id
        and payload.get("idempotency_key") == operation.idempotency_key
        and payload.get("reconcile_fencing_token") == claim.operation_fencing_token
    )
    if (
        absence_evidence
        and definition.safe_retry_on_absence
        and manifest_allows_tool(task.manifest_json, operation.tool_name)
        and operation.dispatched_attempt_count <= definition.max_safe_retries
    ):
        attempt = session.get(Attempt, claim.attempt_id)
        if attempt is not None:
            attempt.response_status = status_code
            attempt.response_json = payload
            attempt.error_json = {
                "class": "DURABLE_ABSENCE_CONFIRMED",
                "original_attempt_status": "UNKNOWN",
                "idempotency_key": operation.idempotency_key,
                "dispatch_attempt_number": operation.dispatched_attempt_count + 1,
                "reconciliation_evidence": payload,
            }
        operation.status = "PENDING"
        operation.available_at = now
        operation.lease_owner = None
        operation.lease_until = None
        operation.current_attempt_id = None
        operation.reconcile_after = None
        operation.dispatch_generation += 1
        operation.error_json = {
            "class": "SAFE_RETRY_AFTER_DURABLE_ABSENCE",
            "evidence_status": status_code,
            "evidence": payload,
            "generation": operation.dispatch_generation,
            "maximum_safe_retries": definition.max_safe_retries,
            "operation_id": operation.operation_id,
            "idempotency_key": operation.idempotency_key,
            "arguments_sha256": hashlib.sha256(
                json.dumps(operation.arguments_json, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest(),
        }
        operation.state_version += 1
        session.add(
            OutboxEvent(
                operation_id=operation.operation_id,
                generation=operation.dispatch_generation,
                status="PENDING",
                available_at=now,
            )
        )
        return "PENDING"

    # An unmarked 404 or unavailable lookup is not proof that the
    # original request is safe to repeat. Keep UNKNOWN and check again.
    delay = min(300, 2 ** min(operation.reconcile_attempt_count + 1, 8))
    operation.status = "UNKNOWN"
    operation.lease_owner = None
    operation.lease_until = None
    operation.reconcile_after = seconds_from_now(delay)
    operation.error_json = {
        "class": "RECONCILIATION_INCONCLUSIVE",
        "status": status_code,
        "evidence": payload,
        "error": error,
    }
    operation.state_version += 1
    return "UNKNOWN"
