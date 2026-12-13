"""Recover abandoned leases and close overdue business-worker query windows."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db import server_now
from app.models import Attempt, Operation, OutboxEvent, RuntimeOperationPolicy, Task
from app.query_window import lock_policy, stop_if_expired


def _lock_candidate(session: Session, task_id: str, operation_id: str) -> Operation | None:
    """Use Task -> Operation order, skipping rows currently being processed."""
    task = session.scalar(select(Task).where(Task.task_id == task_id).with_for_update(skip_locked=True))
    if task is None:
        return None
    return session.scalar(
        select(Operation)
        .where(Operation.operation_id == operation_id, Operation.task_id == task_id)
        .with_for_update(skip_locked=True)
    )


def recover_expired_work(session: Session) -> dict[str, int]:
    """Recover work with the same Task -> Operation lock order as execution.

    Candidate discovery is a non-locking read. For each candidate, the scanner
    then locks its Task followed by its Operation and rechecks the state. A row
    that changed since discovery is skipped. This avoids holding an Operation
    lock while waiting for the Task lock used by workers.
    """
    counts = {"claimed": 0, "unknown": 0, "reconciling": 0, "query_windows_expired": 0}

    _recover_operation_leases(session, counts)
    _expire_query_windows(session, counts)
    session.flush()
    return counts


def _recover_operation_leases(session: Session, counts: dict[str, int]) -> None:
    now = server_now(session)
    expired_candidates = session.execute(
        select(Operation.operation_id, Operation.task_id)
        .join(Task, Task.task_id == Operation.task_id)
        .where(
            Task.manifest_json["execution_mode"].as_string().in_(("external_tool", "external_worker_tool")),
            Operation.status.in_(("CLAIMED", "DISPATCHED", "RUNNING", "RECONCILING")),
            Operation.lease_until <= now,
        )
        .order_by(Operation.task_id, Operation.operation_id)
        .limit(300)
    ).all()

    for operation_id, task_id in expired_candidates:
        operation = _lock_candidate(session, task_id, operation_id)
        now = server_now(session)
        if operation is None or operation.lease_until is None or operation.lease_until > now:
            continue

        if operation.status == "CLAIMED":
            # This state has not crossed the send barrier, so it is safe to claim again.
            if operation.current_attempt_id:
                attempt = session.get(Attempt, operation.current_attempt_id)
                if attempt is not None and attempt.status == "CLAIMED":
                    attempt.status = "ABANDONED"
                    attempt.finished_at = now
                    attempt.error_json = {"class": "LEASE_EXPIRED_BEFORE_DISPATCH"}
            operation.status = "PENDING"
            operation.lease_owner = None
            operation.lease_until = None
            operation.current_attempt_id = None
            operation.state_version += 1
            event = session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.operation_id == operation.operation_id,
                    OutboxEvent.generation == operation.dispatch_generation,
                )
                .with_for_update()
            )
            if event is not None:
                event.status = "PENDING"
                event.available_at = now
                event.lease_owner = None
                event.lease_until = None
            counts["claimed"] += 1
        elif operation.status in ("DISPATCHED", "RUNNING"):
            # After the send barrier a crash cannot prove whether the request arrived.
            if operation.current_attempt_id:
                attempt = session.get(Attempt, operation.current_attempt_id)
                if attempt is not None and attempt.status in ("DISPATCHED", "RUNNING"):
                    attempt.status = "UNKNOWN"
                    attempt.finished_at = now
                    attempt.error_json = {"class": "LEASE_EXPIRED_AFTER_DISPATCH"}
            operation.status = "UNKNOWN"
            operation.lease_owner = None
            operation.lease_until = None
            operation.reconcile_after = now
            operation.error_json = {
                "class": "LEASE_EXPIRED_AFTER_DISPATCH",
                "message": "external result may be unknown",
            }
            operation.state_version += 1
            counts["unknown"] += 1
        elif operation.status == "RECONCILING":
            if operation.current_attempt_id:
                attempt = session.get(Attempt, operation.current_attempt_id)
                if attempt is not None and attempt.status in ("CLAIMED", "DISPATCHED", "RUNNING"):
                    attempt.status = "UNKNOWN"
                    attempt.finished_at = now
                    attempt.error_json = {"class": "RECONCILIATION_LEASE_EXPIRED"}
            operation.status = "UNKNOWN"
            operation.lease_owner = None
            operation.lease_until = None
            operation.reconcile_after = now
            operation.error_json = {"class": "RECONCILIATION_LEASE_EXPIRED"}
            operation.state_version += 1
            counts["reconciling"] += 1


def _expire_query_windows(session: Session, counts: dict[str, int]) -> None:
    # A bounded remote wait is a terminal automatic-recovery boundary. Once
    # crossed, fence any old live worker, expose UNKNOWN, and stop scheduling
    # query callbacks. We do not infer business failure or resend the request.
    expired_remote_candidates = session.execute(
        select(Operation.operation_id, Operation.task_id)
        .join(Task, Task.task_id == Operation.task_id)
        .join(RuntimeOperationPolicy, RuntimeOperationPolicy.operation_id == Operation.operation_id)
        .where(
            Task.manifest_json["execution_mode"].as_string() == "external_worker_tool",
            Operation.status.not_in(("SUCCEEDED", "FAILED")),
            RuntimeOperationPolicy.query_deadline_at <= server_now(session),
            RuntimeOperationPolicy.stopped_at.is_(None),
        )
        .order_by(RuntimeOperationPolicy.query_deadline_at, Operation.created_at)
        .limit(1000)
    ).all()
    for operation_id, task_id in expired_remote_candidates:
        operation = _lock_candidate(session, task_id, operation_id)
        if operation is None:
            continue
        policy = lock_policy(session, operation_id)
        now = server_now(session)
        if policy is None or not stop_if_expired(operation, policy, now):
            continue
        if operation.current_attempt_id:
            attempt = session.get(Attempt, operation.current_attempt_id)
            if attempt is not None and attempt.status in ("CLAIMED", "DISPATCHED", "RUNNING", "UNKNOWN"):
                attempt.status = "UNKNOWN"
                attempt.finished_at = now
                attempt.error_json = {
                    "class": "REMOTE_QUERY_WINDOW_EXPIRED",
                    "query_deadline_at": policy.query_deadline_at.isoformat(),
                }
        counts["query_windows_expired"] += 1
