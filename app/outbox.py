"""Reserve and acknowledge in separate transactions around the Redis write."""

import json

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from app.db import run_transaction, seconds_from_now, server_now
from app.models import Operation, OutboxEvent, Task

CHANNEL = "production-agent-runtime:operation-wakeups:sdk"


def publish_one(session_factory, redis_client, worker_id: str, lease_seconds: int) -> bool:
    """Publish one transactional Outbox event to Redis at least once."""

    def reserve(session: Session):
        now = server_now(session)
        event = session.scalar(
            select(OutboxEvent)
            .where(
                OutboxEvent.available_at <= now,
                (OutboxEvent.status == "PENDING")
                | ((OutboxEvent.status == "PUBLISHING") & (OutboxEvent.lease_until <= now)),
            )
            .order_by(OutboxEvent.available_at, OutboxEvent.created_at)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if event is None:
            return None
        event.status = "PUBLISHING"
        event.lease_owner = worker_id
        event.lease_until = seconds_from_now(lease_seconds)
        event.fencing_token += 1
        event.publish_attempt_count += 1
        session.flush()
        payload = {"event_id": event.event_id, "operation_id": event.operation_id, "generation": event.generation}
        name, version = session.execute(
            select(Operation.tool_name, Task.manifest_json["tools"][0]["version"].as_string())
            .join(Task, Task.task_id == Operation.task_id)
            .where(Operation.operation_id == event.operation_id)
        ).one()
        payload.update(tool=name, version=version)
        return event.event_id, payload, event.fencing_token

    reservation = run_transaction(session_factory, reserve)
    if reservation is None:
        return False
    event_id, payload, fence = reservation
    try:
        redis_client.publish(CHANNEL, json.dumps(payload))
    except Exception as exc:
        error_message = f"{type(exc).__name__}: {str(exc)[:500]}"

        def fail(session: Session) -> None:
            event = session.scalar(
                select(OutboxEvent).where(OutboxEvent.event_id == event_id).with_for_update()
            )
            if (
                event
                and event.status == "PUBLISHING"
                and event.lease_owner == worker_id
                and event.fencing_token == fence
            ):
                event.status = "PENDING"
                event.lease_owner = None
                event.lease_until = None
                delay = min(60, 2 ** min(event.publish_attempt_count, 6))
                event.available_at = seconds_from_now(delay)
                event.last_error = error_message

        run_transaction(session_factory, fail)
        return True

    def finish(session: Session) -> None:
        now = server_now(session)
        session.execute(
            update(OutboxEvent)
            .where(
                OutboxEvent.event_id == event_id,
                OutboxEvent.status == "PUBLISHING",
                OutboxEvent.lease_owner == worker_id,
                OutboxEvent.fencing_token == fence,
                OutboxEvent.lease_until > now,
            )
            .values(status="PUBLISHED", published_at=now, lease_owner=None, lease_until=None)
        )

    run_transaction(session_factory, finish)
    return True
