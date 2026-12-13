"""Execute registered built-in tools and coordinate background recovery.

MySQL decides ownership. Redis only wakes workers; every action is rechecked
against the current MySQL state before a tool request can be sent.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.db import SessionLocal, run_transaction, seconds_from_now, server_now
from app.models import Attempt, Operation, OutboxEvent, Task
from app.outbox import REDIS_QUEUE, publish_one
from app.reconciliation import reconcile_operation
from app.recovery import recover_expired_work
from app.runtime import OperationClaim, finish_call
from app.tool_adapters import ToolAdapter, ToolCallContext, make_adapter
from app.tool_registry import manifest_allows_tool, order_create_result_matches

SAFE_FINAL_HTTP_ERRORS = {400, 401, 403, 404, 409, 422}


def _owns_attempt(operation: Operation, claim: OperationClaim, now: datetime) -> bool:
    return (
        operation.lease_owner == claim.worker_id
        and operation.fencing_token == claim.operation_fencing_token
        and operation.current_attempt_id == claim.attempt_id
        and operation.lease_until is not None
        and operation.lease_until > now
    )


class Worker:
    def __init__(
        self,
        worker_id: str | None = None,
        *,
        business_base_url: str | None = None,
        redis_url: str | None = None,
        lease_seconds: int = 30,
        request_timeout: float = 15.0,
        poll_interval: float = 0.5,
        session_factory=SessionLocal,
    ) -> None:
        self.worker_id = worker_id or f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
        self.business_base_url = (
            business_base_url or os.getenv("BUSINESS_BASE_URL", "http://business:8001")
        ).rstrip("/")
        self.gateway_base_url = os.getenv("TOOL_GATEWAY_BASE_URL", "http://tool-gateway:8004").rstrip("/")
        self.gateway_shared_token = os.getenv("TOOL_GATEWAY_SHARED_TOKEN", "")
        self.redis_url = redis_url or os.getenv("REDIS_URL", "redis://redis:6379/0")
        self.lease_seconds = lease_seconds
        self.request_timeout = request_timeout
        self.poll_interval = poll_interval
        self._prefer_reconciliation = False
        self.session_factory = session_factory
        self.redis = None
        try:
            import redis

            self.redis = redis.Redis.from_url(self.redis_url, decode_responses=True, socket_timeout=1)
        except Exception:
            # MySQL polling remains the recovery path if Redis is down/unavailable.
            self.redis = None

    def _next_notification(self) -> tuple[str, int] | None:
        if self.redis is None:
            return None
        try:
            raw = self.redis.rpop(REDIS_QUEUE)
            if not raw:
                return None
            payload = json.loads(raw)
            return str(payload["operation_id"]), int(payload["generation"])
        except Exception:
            return None

    def claim_operation(
        self, operation_id: str | None = None, generation: int | None = None
    ) -> OperationClaim | None:
        """Atomically claim a pending Operation and create an Attempt."""

        def claim(session: Session) -> OperationClaim | None:
            now = server_now(session)
            if operation_id:
                candidates = session.execute(
                    select(Operation.operation_id, Operation.task_id).where(
                        Operation.operation_id == operation_id
                    )
                ).all()
            else:
                candidates = session.execute(
                    select(Operation.operation_id, Operation.task_id)
                    .join(Task, Task.task_id == Operation.task_id)
                    .where(
                        Operation.status == "PENDING",
                        Operation.available_at <= now,
                        Task.status == "RUNNING",
                        Task.cancel_requested_at.is_(None),
                        Task.manifest_json["execution_mode"].as_string() == "external_tool",
                    )
                    .order_by(Operation.available_at, Operation.created_at)
                    .limit(200)
                ).all()
            for candidate, task_id in candidates:
                task = session.scalar(
                    select(Task).where(Task.task_id == task_id).with_for_update(skip_locked=True)
                )
                if task is None or task.status != "RUNNING" or task.cancel_requested_at is not None:
                    continue
                if (task.manifest_json or {}).get("execution_mode") != "external_tool":
                    continue
                operation = session.scalar(
                    select(Operation)
                    .where(Operation.operation_id == candidate, Operation.task_id == task_id)
                    .with_for_update(skip_locked=True)
                )
                now = server_now(session)
                if (
                    operation is None
                    or generation is not None
                    and operation.dispatch_generation != generation
                ):
                    continue
                if (
                    operation.status == "CLAIMED"
                    and operation.lease_until is not None
                    and operation.lease_until <= now
                ):
                    old_attempt = (
                        session.get(Attempt, operation.current_attempt_id)
                        if operation.current_attempt_id
                        else None
                    )
                    if old_attempt is not None and old_attempt.status == "CLAIMED":
                        old_attempt.status = "ABANDONED"
                        old_attempt.finished_at = now
                        old_attempt.error_json = {"class": "LEASE_EXPIRED_BEFORE_DISPATCH"}
                elif operation.status != "PENDING" or operation.available_at > now:
                    continue

                operation.status = "CLAIMED"
                operation.lease_owner = self.worker_id
                operation.lease_until = seconds_from_now(self.lease_seconds)
                operation.fencing_token += 1
                operation.attempt_count += 1
                operation.current_attempt_id = str(uuid.uuid4())
                operation.state_version += 1
                attempt = Attempt(
                    attempt_id=operation.current_attempt_id,
                    operation_id=operation.operation_id,
                    attempt_no=operation.attempt_count,
                    worker_id=self.worker_id,
                    operation_fencing_token=operation.fencing_token,
                    task_fencing_token=task.fencing_token,
                    status="CLAIMED",
                )
                session.add(attempt)
                event = session.scalar(
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.operation_id == operation.operation_id,
                        OutboxEvent.generation == operation.dispatch_generation,
                    )
                    .with_for_update()
                )
                if event is None:
                    raise RuntimeError("operation is missing its transactional outbox event")
                session.flush()
                session.refresh(operation, attribute_names=["lease_until"])
                return OperationClaim(
                    operation_id=operation.operation_id,
                    task_id=operation.task_id,
                    tenant_id=operation.tenant_id,
                    worker_id=self.worker_id,
                    attempt_id=attempt.attempt_id,
                    attempt_no=attempt.attempt_no,
                    operation_fencing_token=operation.fencing_token,
                    task_fencing_token=task.fencing_token,
                    lease_until=operation.lease_until,
                    tool_name=operation.tool_name,
                    arguments_json=operation.arguments_json,
                    idempotency_key=operation.idempotency_key,
                    dispatch_generation=operation.dispatch_generation,
                )
            return None

        return run_transaction(self.session_factory, claim)

    def _mark_dispatched(self, claim: OperationClaim) -> bool:
        def mark(session: Session) -> bool:
            task = session.scalar(select(Task).where(Task.task_id == claim.task_id).with_for_update())
            operation = session.scalar(
                select(Operation).where(Operation.operation_id == claim.operation_id).with_for_update()
            )
            now = server_now(session)
            if task is None or operation is None:
                return False
            if task.status != "RUNNING" or task.cancel_requested_at is not None:
                return False
            if not (operation.status == "CLAIMED" and _owns_attempt(operation, claim, now)):
                return False
            if not manifest_allows_tool(task.manifest_json, claim.tool_name):
                operation.status = "FAILED"
                operation.error_json = {"class": "TOOL_NOT_IN_MANIFEST", "tool": claim.tool_name}
                operation.lease_owner = None
                operation.lease_until = None
                attempt = session.get(Attempt, claim.attempt_id)
                if attempt:
                    attempt.status = "FAILED"
                    attempt.finished_at = now
                    attempt.error_json = operation.error_json
                session.flush()
                finish_call(task, operation)
                return False
            attempt = session.get(Attempt, claim.attempt_id)
            if attempt is None or attempt.status != "CLAIMED":
                return False
            operation.status = "DISPATCHED"
            operation.dispatched_attempt_count += 1
            operation.state_version += 1
            attempt.status = "DISPATCHED"
            attempt.request_started_at = now
            return True

        return run_transaction(self.session_factory, mark)

    def _mark_running(self, claim: OperationClaim) -> bool:
        def mark(session: Session) -> bool:
            operation = session.scalar(
                select(Operation).where(Operation.operation_id == claim.operation_id).with_for_update()
            )
            now = server_now(session)
            if operation is None or not (
                operation.status == "DISPATCHED" and _owns_attempt(operation, claim, now)
            ):
                return False
            operation.status = "RUNNING"
            operation.state_version += 1
            attempt = session.get(Attempt, claim.attempt_id)
            if attempt is not None:
                attempt.status = "RUNNING"
            return True

        return run_transaction(self.session_factory, mark)

    def _heartbeat(self, claim: OperationClaim, stop: threading.Event, lost: threading.Event) -> None:
        interval = max(1.0, self.lease_seconds / 3)
        while not stop.wait(interval):

            def renew(session: Session) -> bool:
                now = server_now(session)
                result = session.execute(
                    update(Operation)
                    .where(
                        Operation.operation_id == claim.operation_id,
                        Operation.status.in_(("DISPATCHED", "RUNNING")),
                        Operation.lease_owner == claim.worker_id,
                        Operation.fencing_token == claim.operation_fencing_token,
                        Operation.current_attempt_id == claim.attempt_id,
                        Operation.lease_until > now,
                    )
                    .values(
                        lease_until=seconds_from_now(self.lease_seconds),
                        state_version=Operation.state_version + 1,
                    )
                )
                return result.rowcount == 1

            try:
                if not run_transaction(self.session_factory, renew):
                    lost.set()
                    return
            except Exception:
                lost.set()
                return

    def _adapter(self, tool_name: str) -> ToolAdapter:
        return make_adapter(
            tool_name,
            business_base_url=self.business_base_url,
            gateway_base_url=self.gateway_base_url,
            gateway_shared_token=self.gateway_shared_token,
            timeout=self.request_timeout,
        )

    def _send_http(self, claim: OperationClaim) -> tuple[int, dict[str, Any]]:
        context = ToolCallContext(
            tool_name=claim.tool_name,
            operation_id=claim.operation_id,
            task_id=claim.task_id,
            tenant_id=claim.tenant_id,
            attempt_id=claim.attempt_id,
            worker_id=claim.worker_id,
            operation_fencing_token=claim.operation_fencing_token,
            task_fencing_token=claim.task_fencing_token,
            idempotency_key=claim.idempotency_key,
            arguments=claim.arguments_json,
        )
        response = self._adapter(context.tool_name).execute(context)
        return response.status_code, response.payload

    def _persist_result(
        self,
        claim: OperationClaim,
        status_code: int | None,
        payload: dict[str, Any] | None,
        error: dict[str, Any] | None,
    ) -> str:
        if claim.tool_name == "order.create":
            valid_order_response = (
                error is None
                and status_code in (200, 201)
                and order_create_result_matches(claim.operation_id, claim.arguments_json, payload)
            )
            # A 409 may mean the key or operation ID is already bound remotely.
            # Reconcile it before deciding whether this operation failed.
            if valid_order_response:
                result_state = "SUCCEEDED"
            elif status_code == 409:
                result_state = "UNKNOWN"
            elif status_code in SAFE_FINAL_HTTP_ERRORS:
                result_state = "FAILED"
            else:
                result_state = "UNKNOWN"
        else:
            # Preserve the established behavior for read-only business tools.
            result_state = (
                "SUCCEEDED"
                if error is None and status_code is not None and 200 <= status_code < 300
                else "FAILED"
                if status_code in SAFE_FINAL_HTTP_ERRORS
                else "UNKNOWN"
            )

        def persist(session: Session) -> str:
            task = session.scalar(select(Task).where(Task.task_id == claim.task_id).with_for_update())
            operation = session.scalar(
                select(Operation).where(Operation.operation_id == claim.operation_id).with_for_update()
            )
            attempt = session.get(Attempt, claim.attempt_id)
            now = server_now(session)
            if (
                task is None
                or operation is None
                or attempt is None
                or not (
                    operation.status in ("DISPATCHED", "RUNNING") and _owns_attempt(operation, claim, now)
                )
            ):
                return operation.status if operation is not None else "UNKNOWN"
            operation.status = result_state
            operation.lease_owner = None
            operation.lease_until = None
            operation.result_json = payload if result_state == "SUCCEEDED" else None
            if result_state == "FAILED":
                operation.error_json = {"class": "BUSINESS_REJECTED", "status": status_code, "body": payload}
            elif result_state == "UNKNOWN":
                operation.error_json = error or {
                    "class": "UNCONFIRMED_HTTP_RESULT",
                    "status": status_code,
                    "body": payload,
                }
                operation.reconcile_after = now
            else:
                operation.error_json = None
            operation.state_version += 1
            attempt.status = result_state
            attempt.finished_at = now
            attempt.response_status = status_code
            attempt.response_json = payload
            attempt.error_json = operation.error_json
            session.flush()
            if result_state in ("SUCCEEDED", "FAILED"):
                finish_call(task, operation)
            return result_state

        return run_transaction(self.session_factory, persist)

    def _execute(self, claim: OperationClaim) -> str:
        if not self._mark_dispatched(claim):
            return "NOT_DISPATCHED"
        if not self._mark_running(claim):
            # DISPATCHED was committed, so recovery must treat it as UNKNOWN.
            return "UNKNOWN"

        stop = threading.Event()
        lost = threading.Event()
        heartbeat = threading.Thread(target=self._heartbeat, args=(claim, stop, lost), daemon=True)
        heartbeat.start()
        status_code: int | None = None
        payload: dict[str, Any] | None = None
        error: dict[str, Any] | None = None
        try:
            status_code, payload = self._send_http(claim)
        except Exception as exc:  # Request may have reached the remote service.
            error = {"class": type(exc).__name__, "message": str(exc)[:1000]}
        finally:
            stop.set()
            heartbeat.join(timeout=2)
        if lost.is_set():
            # A stale result must never overwrite the current owner's state.
            return "UNKNOWN"
        return self._persist_result(claim, status_code, payload, error)

    def publish_one(self) -> bool:
        return publish_one(self.session_factory, self.redis, self.worker_id, self.lease_seconds)

    def reconcile_operation(self, operation_id: str) -> str:
        return reconcile_operation(
            self.session_factory, operation_id, self.worker_id, self.lease_seconds, self._lookup_result
        )

    def _lookup_result(self, context: ToolCallContext) -> tuple[int, dict[str, Any]]:
        response = self._adapter(context.tool_name).reconcile(context)
        return response.status_code, response.payload

    def process_once(self) -> bool:
        """Run recovery, publish a wakeup, then execute or reconcile one item."""
        with self.session_factory.begin() as session:
            recover_expired_work(session)
        self.publish_one()
        # Alternate when both queues stay busy. Never discard a wakeup to do a lookup.
        if self._prefer_reconciliation and self._reconcile_one():
            self._prefer_reconciliation = False
            return True
        notification = self._next_notification()
        claim = self.claim_operation(*notification) if notification else None
        if claim is None:
            claim = self.claim_operation()
        if claim is not None:
            self._execute(claim)
            self._prefer_reconciliation = True
            return True
        if self._prefer_reconciliation:
            self._prefer_reconciliation = False
            return False
        return self._reconcile_one()

    def _reconcile_one(self) -> bool:
        with self.session_factory() as session:
            unknown_id = session.scalar(
                select(Operation.operation_id)
                .join(Task, Task.task_id == Operation.task_id)
                .where(
                    Operation.status == "UNKNOWN",
                    (
                        Operation.reconcile_after.is_(None)
                        | (Operation.reconcile_after <= func.utc_timestamp())
                    ),
                    Task.manifest_json["execution_mode"].as_string() == "external_tool",
                )
                .order_by(Operation.reconcile_after, Operation.updated_at)
                .limit(1)
            )
        if unknown_id:
            self.reconcile_operation(unknown_id)
            return True
        return False

    def run_forever(self) -> None:
        while True:
            try:
                worked = self.process_once()
            except Exception as exc:
                print(
                    json.dumps({"level": "error", "worker_id": self.worker_id, "error": str(exc)[:1000]}),
                    flush=True,
                )
                worked = False
            if not worked:
                time.sleep(self.poll_interval)


def main() -> None:
    Worker().run_forever()


if __name__ == "__main__":
    main()
