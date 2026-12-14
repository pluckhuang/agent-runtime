"""Reconcile built-in tools. The external lookup runs outside MySQL locks."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from sqlalchemy.orm import Session

from app.db import seconds_from_now, server_now
from app.models import Attempt, Operation, OutboxEvent, Task
from app.runtime import finish_call
from app.tool_registry import (
    get_tool_definition,
    manifest_allows_tool,
    order_create_result_matches,
)


def persist_lookup(
    session: Session,
    task: Task,
    operation: Operation,
    attempt: Attempt,
    payload: dict[str, Any] | None,
    error: dict[str, Any] | None,
) -> str:
    """Apply an SDK query to the rows already locked and fenced by complete_work."""
    now = server_now(session)
    status_code = attempt.response_status
    attempt.finished_at = now
    attempt.response_json = {"phase": "query", "evidence": payload}
    attempt.status = "UNKNOWN"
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
        attempt.status = "SUCCEEDED"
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
        and payload.get("reconcile_fencing_token") == operation.fencing_token
    )
    if (
        absence_evidence
        and definition.safe_retry_on_absence
        and manifest_allows_tool(task.manifest_json, operation.tool_name)
        and operation.dispatched_attempt_count <= definition.max_safe_retries
    ):
        attempt.error_json = {
            "class": "DURABLE_ABSENCE_CONFIRMED",
            "dispatch_attempt_number": operation.dispatched_attempt_count + 1,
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
    attempt.error_json = operation.error_json
    return "UNKNOWN"
