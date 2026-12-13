"""A remote operation has one query window, even across replays and restarts."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db import seconds_from_now
from app.models import Operation, RuntimeOperationPolicy
from app.remote_tools import QUERY_WINDOW_SECONDS


def create_query_window(session: Session, operation_id: str) -> None:
    session.add(
        RuntimeOperationPolicy(
            operation_id=operation_id,
            query_deadline_at=seconds_from_now(QUERY_WINDOW_SECONDS),
        )
    )
    session.flush()


def lock_policy(session: Session, operation_id: str) -> RuntimeOperationPolicy | None:
    """The caller already holds the Task and Operation locks."""
    return session.scalar(
        select(RuntimeOperationPolicy)
        .where(RuntimeOperationPolicy.operation_id == operation_id)
        .with_for_update()
    )


def stop_if_expired(operation: Operation, policy: RuntimeOperationPolicy, now: datetime) -> bool:
    """Invalidate outstanding work once. Callers record their own Attempt evidence."""
    if policy.stopped_at is not None or policy.query_deadline_at > now:
        return False
    if operation.status in ("SUCCEEDED", "FAILED"):
        return False
    operation.status = "UNKNOWN"
    operation.lease_owner = None
    operation.lease_until = None
    operation.fencing_token += 1
    operation.reconcile_after = None
    policy.stopped_at = now
    operation.error_json = {
        "class": "REMOTE_QUERY_WINDOW_EXPIRED",
        "query_deadline_at": policy.query_deadline_at.isoformat(),
        "automatic_query_stopped": True,
    }
    operation.state_version += 1
    return True
