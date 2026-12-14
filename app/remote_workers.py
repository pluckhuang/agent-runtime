"""Business-worker state transitions. The caller owns the transaction."""

from __future__ import annotations

import os
import uuid
from typing import Any, Literal

from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, model_validator
from referencing import Registry
from sqlalchemy import and_, or_, select, tuple_
from sqlalchemy.orm import Session

from app.db import seconds_from_now, server_now
from app.models import Attempt, Operation, OutboxEvent, RuntimeOperationPolicy, Task
from app.query_window import lock_policy, stop_if_expired
from app.remote_tools import lookup_tool_contract
from app.runtime import finish_call

MAX_SAFE_RETRIES = 4
TERMINAL_STATES = {"SUCCEEDED", "FAILED"}
LEASE_SECONDS = max(1, min(300, int(os.getenv("RUNTIME_WORKER_LEASE_SECONDS", "30"))))


class ContractConflict(ValueError):
    """The registered contract no longer matches the pinned task."""


class InvalidToolResult(ValueError):
    """The result failed output validation."""


class WorkerIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    operation_id: str = Field(min_length=36, max_length=36)
    attempt_id: str = Field(min_length=36, max_length=36)
    worker_id: str = Field(min_length=1, max_length=255)
    operation_fencing_token: int = Field(ge=1)
    task_fencing_token: int = Field(ge=0)


class AbsenceEvidence(BaseModel):
    """A trusted Worker attests to the result of a downstream lookup."""

    model_config = ConfigDict(extra="forbid", strict=True)
    operation_id: str = Field(min_length=36, max_length=36)
    idempotency_key: str = Field(min_length=1, max_length=255)
    evidence_ref: str = Field(min_length=1, max_length=255, pattern=r"\S")
    durable_idempotency: bool


class WorkerResult(WorkerIdentity):
    state: Literal["SUCCEEDED", "FAILED", "PENDING", "UNKNOWN", "CONFIRMED_ABSENT"]
    retry_evidence: AbsenceEvidence | None = None
    result: Any = None
    error: dict[str, Any] | None = None
    query_context: Any = None
    next_poll_seconds: float | None = Field(default=None, ge=0.1, le=3600)

    @model_validator(mode="after")
    def check_evidence(self):
        if self.state == "CONFIRMED_ABSENT":
            if not self.retry_evidence or not self.retry_evidence.durable_idempotency:
                raise ValueError("A verified lookup with durable idempotency is required")
            if any(
                item is not None
                for item in (self.result, self.error, self.query_context, self.next_poll_seconds)
            ):
                raise ValueError("An absence report cannot include another outcome")
        elif self.retry_evidence is not None:
            raise ValueError("Only a confirmed absence can carry retry evidence")
        return self


def _manifest_tool(task: Task) -> tuple[str, str] | None:
    manifest = task.manifest_json or {}
    if manifest.get("execution_mode") != "external_worker_tool":
        return None
    tools = manifest.get("tools") or []
    if len(tools) != 1 or not isinstance(tools[0], dict):
        return None
    item = tools[0]
    name = item.get("tool_id")
    version = item.get("version")
    if not isinstance(name, str) or not isinstance(version, str):
        return None
    return name, version


def due_work(capabilities: set[tuple[str, str]], now):
    """Share eligibility between periodic wakeups and authoritative claims.

    The caller still checks ownership and
    revalidates the operation under row locks before issuing a lease.
    """
    version = Task.manifest_json["tools"][0]["version"].as_string()
    mode = Task.manifest_json["execution_mode"].as_string()
    return (
        select(Operation.operation_id, Operation.task_id, Operation.tool_name, version.label("version"))
        .join(Task, Task.task_id == Operation.task_id)
        .join(RuntimeOperationPolicy, RuntimeOperationPolicy.operation_id == Operation.operation_id)
        .where(
            tuple_(Operation.tool_name, version).in_(capabilities),
            Task.tenant_id == "default",
            Task.status == "RUNNING",
            Task.cancel_requested_at.is_(None),
            RuntimeOperationPolicy.stopped_at.is_(None),
            mode == "external_worker_tool",
            RuntimeOperationPolicy.query_deadline_at > now,
            or_(
                and_(Operation.status == "PENDING", Operation.available_at <= now),
                and_(
                    Operation.status.in_(("AWAITING_RESULT", "UNKNOWN")),
                    or_(Operation.reconcile_after.is_(None), Operation.reconcile_after <= now),
                ),
            ),
        )
    )


def claim_one(
    session: Session, worker_id: str, capabilities: set[tuple[str, str]], *, limit: int
) -> dict[str, Any] | None:
    if not capabilities:
        return None
    candidates = session.execute(
        due_work(capabilities, server_now(session))
        .with_only_columns(Operation.operation_id, Operation.task_id)
        .order_by(Operation.available_at, Operation.created_at, Operation.status == "PENDING")
        .limit(limit)
    ).all()
    for operation_id, task_id in candidates:
        task = session.scalar(select(Task).where(Task.task_id == task_id).with_for_update(skip_locked=True))
        if task is None or task.status != "RUNNING" or task.cancel_requested_at is not None:
            continue
        operation = session.scalar(
            select(Operation)
            .where(Operation.operation_id == operation_id, Operation.task_id == task_id)
            .with_for_update(skip_locked=True)
        )
        if operation is None or operation.status not in {"PENDING", "AWAITING_RESULT", "UNKNOWN"}:
            continue
        policy = lock_policy(session, operation.operation_id)
        now = server_now(session)
        if operation.lease_owner is not None and operation.lease_until and operation.lease_until > now:
            continue
        if policy is None or policy.stopped_at is not None or policy.query_deadline_at <= now:
            continue
        manifest_contract = _manifest_tool(task)
        if (
            manifest_contract is None
            or manifest_contract not in capabilities
            or manifest_contract[0] != operation.tool_name
        ):
            continue
        if (
            lookup_tool_contract(
                session,
                tenant_id=operation.tenant_id,
                tool_name=manifest_contract[0],
                version=manifest_contract[1],
            )
            is None
        ):
            continue
        phase = "execute" if operation.status == "PENDING" else "query"
        if phase == "query" and operation.reconcile_after is not None and operation.reconcile_after > now:
            continue
        if phase == "execute" and operation.available_at > now:
            continue

        operation.lease_owner = worker_id
        operation.lease_until = seconds_from_now(LEASE_SECONDS)
        operation.fencing_token += 1
        operation.attempt_count += 1
        operation.current_attempt_id = str(uuid.uuid4())
        operation.state_version += 1
        if phase == "execute":
            operation.status = "CLAIMED"
        else:
            operation.status = "RECONCILING"
            operation.reconcile_attempt_count += 1
        attempt = Attempt(
            attempt_id=operation.current_attempt_id,
            operation_id=operation.operation_id,
            attempt_no=operation.attempt_count,
            worker_id=worker_id,
            operation_fencing_token=operation.fencing_token,
            task_fencing_token=task.fencing_token,
            status="CLAIMED",
            response_json={"phase": phase},
        )
        session.add(attempt)
        session.flush()
        session.refresh(operation, attribute_names=["lease_until"])
        return {
            "operation_id": operation.operation_id,
            "attempt_id": attempt.attempt_id,
            "task_id": operation.task_id,
            "tenant_id": operation.tenant_id,
            "worker_id": worker_id,
            "operation_fencing_token": operation.fencing_token,
            "task_fencing_token": task.fencing_token,
            "phase": phase,
            "tool": operation.tool_name,
            "version": manifest_contract[1],
            "arguments": operation.arguments_json,
            "idempotency_key": operation.idempotency_key,
            "query_context": (operation.result_json or {}).get("query_context")
            if isinstance(operation.result_json, dict)
            else None,
            "lease_until": operation.lease_until.isoformat() if operation.lease_until else None,
            "lease_seconds": LEASE_SECONDS,
        }
    return None


def _locked_identity(session: Session, identity: WorkerIdentity) -> tuple[Task, Operation, Attempt] | None:
    task_id = session.scalar(select(Operation.task_id).where(Operation.operation_id == identity.operation_id))
    if task_id is None:
        return None
    task = session.scalar(select(Task).where(Task.task_id == task_id).with_for_update())
    operation = session.scalar(
        select(Operation)
        .where(Operation.operation_id == identity.operation_id, Operation.task_id == task_id)
        .with_for_update()
    )
    attempt = session.scalar(
        select(Attempt)
        .where(Attempt.attempt_id == identity.attempt_id, Attempt.operation_id == identity.operation_id)
        .with_for_update()
    )
    if task is None or operation is None or attempt is None:
        return None
    valid = (
        task.status == "RUNNING"
        and task.cancel_requested_at is None
        and task.fencing_token == identity.task_fencing_token
        and operation.lease_owner == identity.worker_id
        and operation.fencing_token == identity.operation_fencing_token
        and operation.current_attempt_id == identity.attempt_id
        and operation.lease_until is not None
        and operation.lease_until > server_now(session)
        and attempt.worker_id == identity.worker_id
        and attempt.operation_fencing_token == identity.operation_fencing_token
        and attempt.task_fencing_token == identity.task_fencing_token
    )
    return (task, operation, attempt) if valid else None


def _window_allows_work(session: Session, operation: Operation, attempt: Attempt) -> bool:
    """Fence a late worker even when no background scanner has run yet."""
    policy = lock_policy(session, operation.operation_id)
    if policy is None or policy.stopped_at is not None:
        return False
    now = server_now(session)
    if stop_if_expired(operation, policy, now):
        attempt.status = "UNKNOWN"
        attempt.finished_at = now
        attempt.error_json = operation.error_json
        return False
    return operation.lease_until is not None and operation.lease_until > now


def mark_dispatched(session: Session, identity: WorkerIdentity) -> bool:
    locked = _locked_identity(session, identity)
    if locked is None:
        return False
    _, operation, attempt = locked
    if attempt.status != "CLAIMED" or operation.status not in {"CLAIMED", "RECONCILING"}:
        return False
    if not _window_allows_work(session, operation, attempt):
        return False
    attempt.status = "DISPATCHED"
    attempt.request_started_at = server_now(session)
    if operation.status == "CLAIMED":
        operation.status = "DISPATCHED"
        operation.dispatched_attempt_count += 1
    operation.state_version += 1
    return True


def renew(session: Session, identity: WorkerIdentity) -> bool:
    locked = _locked_identity(session, identity)
    if locked is None:
        return False
    _, operation, attempt = locked
    if attempt.status != "DISPATCHED" or operation.status not in {"DISPATCHED", "RECONCILING"}:
        return False
    if not _window_allows_work(session, operation, attempt):
        return False
    operation.lease_until = seconds_from_now(LEASE_SECONDS)
    operation.state_version += 1
    return True


def _record_unresolved(operation: Operation, result: WorkerResult, phase: str) -> None:
    """Keep the original receipt across queries that provide no new reference."""
    if result.state == "PENDING":
        previous = (
            operation.result_json if phase == "query" and isinstance(operation.result_json, dict) else {}
        )
        operation.result_json = {
            "query_context": result.query_context
            if result.query_context is not None
            else previous.get("query_context"),
            "submission_result": result.result
            if result.result is not None
            else previous.get("submission_result"),
        }
        operation.status = "AWAITING_RESULT"
        operation.error_json = None
    else:
        operation.status = "UNKNOWN"
        if result.query_context is not None:
            operation.result_json = {
                "query_context": result.query_context,
                "submission_result": result.result,
            }
        operation.error_json = result.error or {"class": "WORKER_RESULT_UNKNOWN", "phase": phase}


def _resolve_absence(
    session: Session, task: Task, operation: Operation, attempt: Attempt, result: WorkerResult
) -> str | None:
    """Schedule at most one new execution per accepted proof, in this same transaction."""
    if operation.status != "RECONCILING" or (attempt.response_json or {}).get("phase") != "query":
        raise InvalidToolResult("Only a query can confirm absence")
    evidence = result.retry_evidence
    if (
        evidence is None
        or evidence.operation_id != operation.operation_id
        or evidence.idempotency_key != operation.idempotency_key
    ):
        raise InvalidToolResult("Lookup evidence does not match the original call")
    budget = task.manifest_json.get("max_safe_retries", 0)
    if not 1 <= budget <= MAX_SAFE_RETRIES:
        raise InvalidToolResult("Safe retries are disabled for this tool version")
    policy = lock_policy(session, operation.operation_id)
    if policy is None or policy.stopped_at is not None:
        return None
    now = server_now(session)
    if stop_if_expired(operation, policy, now):
        attempt.status = "UNKNOWN"
        attempt.finished_at = now
        attempt.error_json = operation.error_json
        return None
    if operation.lease_until is None or operation.lease_until <= now:
        return None

    attempt.status = result.state
    attempt.finished_at = now
    attempt.response_json = {"phase": "query", "retry_evidence": evidence.model_dump()}
    operation.lease_owner = None
    operation.lease_until = None
    operation.reconcile_after = None
    operation.state_version += 1
    # The first dispatch is not a retry. Neither unacknowledged claims nor
    # additional status lookups consume an execution from this budget.
    if operation.dispatch_generation > budget or operation.dispatched_attempt_count > budget:
        policy.stopped_at = now
        operation.status = "UNKNOWN"
        operation.error_json = {"class": "SAFE_RETRY_BUDGET_EXHAUSTED", "evidence_ref": evidence.evidence_ref}
        return operation.status

    operation.status = "PENDING"
    operation.available_at = now
    operation.current_attempt_id = None
    operation.result_json = None
    operation.error_json = None
    operation.dispatch_generation += 1
    session.add(
        OutboxEvent(
            operation_id=operation.operation_id,
            generation=operation.dispatch_generation,
            available_at=now,
        )
    )
    return operation.status


def complete_work(session: Session, result: WorkerResult) -> str | None:
    locked = _locked_identity(session, result)
    if locked is None:
        return None
    task, operation, attempt = locked
    if attempt.status != "DISPATCHED" or operation.status not in {
        "DISPATCHED",
        "RECONCILING",
    }:
        return None
    if result.state == "CONFIRMED_ABSENT":
        return _resolve_absence(session, task, operation, attempt, result)
    if result.state in TERMINAL_STATES and not _window_allows_work(session, operation, attempt):
        return None
    if result.state == "SUCCEEDED":
        manifest_contract = _manifest_tool(task)
        if manifest_contract is None:
            raise ContractConflict("Task no longer has the registered worker tool manifest")
        contract = lookup_tool_contract(
            session,
            tenant_id=task.tenant_id,
            tool_name=manifest_contract[0],
            version=manifest_contract[1],
        )
        success_result = result.result if isinstance(result.result, dict) else {"value": result.result}
        if contract is None:
            raise ContractConflict("Pinned tool contract is no longer registered")
        if contract.output_schema_json is not None:
            try:
                Draft202012Validator(contract.output_schema_json, registry=Registry()).validate(
                    success_result
                )
            except Exception as exc:
                raise InvalidToolResult("Tool result does not match its registered output schema") from exc
    phase = "query" if operation.status == "RECONCILING" else "execute"
    now = server_now(session)
    expired = False
    if result.state == "SUCCEEDED":
        operation.status = "SUCCEEDED"
        operation.result_json = result.result if isinstance(result.result, dict) else {"value": result.result}
        operation.error_json = None
        operation.reconcile_after = None
    elif result.state == "FAILED":
        operation.status = "FAILED"
        operation.result_json = None
        operation.error_json = result.error or {"class": "BUSINESS_REJECTED"}
        operation.reconcile_after = None
    else:
        # A late, non-terminal receipt is useful for manual reconciliation.
        policy = lock_policy(session, operation.operation_id)
        if policy is None or policy.stopped_at is not None:
            return None
        now = server_now(session)
        _record_unresolved(operation, result, phase)
        expired = stop_if_expired(operation, policy, now)
        if not expired:
            next_delay = max(1, int(result.next_poll_seconds or (2 if result.state == "PENDING" else 5)))
            operation.reconcile_after = seconds_from_now(next_delay)

    if not expired:
        operation.lease_owner = None
        operation.lease_until = None
        operation.state_version += 1
    attempt.status = result.state
    attempt.finished_at = now
    attempt.response_json = {
        "phase": phase,
        "state": result.state,
        "result": result.result,
        "query_context": result.query_context,
    }
    attempt.error_json = result.error
    session.flush()
    if result.state in TERMINAL_STATES:
        finish_call(task, operation)
    return operation.status
