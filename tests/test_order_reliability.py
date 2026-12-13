"""Real MySQL/Redis/HTTP acceptance tests for order side effects.

These tests run only in the isolated ``order-tests`` Compose profile. The
Runtime DB and order-service DB use separate MySQL databases and engines.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import redis
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.orm import sessionmaker

from app.models import Attempt, Operation, OutboxEvent, Task
from app.order_service.models import IdempotencyRecord, Order
from app.recovery import recover_expired_work
from app.worker import REDIS_QUEUE, Worker


API_URL = os.getenv("ORDER_RUNTIME_API_URL", "http://test-api:8000")
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_BASE_URL", "http://order-service:8005")
GATEWAY_URL = os.getenv("TOOL_GATEWAY_BASE_URL", "http://tool-gateway:8004")
TASK_POLL_TIMEOUT = float(os.getenv("ORDER_TEST_TIMEOUT_SECONDS", "90"))


@dataclass(frozen=True)
class OrderTestServices:
    runtime_factory: sessionmaker
    order_factory: sessionmaker
    redis_client: redis.Redis


@pytest.fixture(scope="session")
def order_services() -> OrderTestServices:
    if os.getenv("RUN_ORDER_INTEGRATION") != "1":
        pytest.skip("start the isolated Compose order-tests profile to use MySQL, Redis, and HTTP services")

    runtime_url = os.getenv("DATABASE_URL")
    order_url = os.getenv("ORDER_DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")
    if not runtime_url or not order_url or not redis_url:
        pytest.fail("DATABASE_URL, ORDER_DATABASE_URL, and REDIS_URL are required")

    runtime_engine = create_engine(runtime_url, pool_pre_ping=True)
    order_engine = create_engine(order_url, pool_pre_ping=True)
    redis_client = redis.Redis.from_url(redis_url, decode_responses=True)
    services = OrderTestServices(
        runtime_factory=sessionmaker(bind=runtime_engine, expire_on_commit=False, autoflush=False),
        order_factory=sessionmaker(bind=order_engine, expire_on_commit=False, autoflush=False),
        redis_client=redis_client,
    )
    try:
        # This profile has no autonomous Runtime workers. Each test
        # owns its process timing and can therefore inject a real process kill.
        yield services
    finally:
        redis_client.close()
        runtime_engine.dispose()
        order_engine.dispose()


def _order_payload(label: str) -> dict:
    return {
        "customer_id": f"customer-{label}",
        "currency": "USD",
        "items": [{"sku": f"sku-{label}", "quantity": 2, "unit_price_minor": 1299}],
    }


def _start_order_task(services: OrderTestServices, label: str) -> tuple[str, str, dict]:
    request_key = f"order-task-{label}-{uuid4()}"
    payload = _order_payload(label)
    response = httpx.post(
        f"{API_URL}/v1/tool-calls",
        headers={"Idempotency-Key": request_key},
        json={"tool": "order.create", "arguments": payload},
        timeout=10,
    )
    response.raise_for_status()
    task_id = response.json()["task_id"]

    with services.runtime_factory() as session:
        operation = session.scalar(select(Operation).where(Operation.task_id == task_id))
        assert operation is not None
        assert operation.tool_name == "order.create"
        operation_id = operation.operation_id
    return task_id, operation_id, payload


@pytest.fixture
def order_case(order_services: OrderTestServices):
    # The order-tests profile runs pytest serially and has no background Worker.
    # Clearing only the wakeup list leaves durable Outbox rows intact.
    order_services.redis_client.delete(REDIS_QUEUE)
    label = uuid4().hex
    task_id, operation_id, payload = _start_order_task(order_services, label)
    with order_services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        stable_identity = (operation.operation_id, operation.idempotency_key, dict(operation.arguments_json))
    yield order_services, task_id, operation_id, payload, stable_identity

    with order_services.runtime_factory.begin() as session:
        task = session.get(Task, task_id)
        if task is not None:
            session.delete(task)


def _new_worker(services: OrderTestServices, name: str, *, lease_seconds: int = 10) -> Worker:
    return Worker(worker_id=name, lease_seconds=lease_seconds, session_factory=services.runtime_factory)


def _wait_for_marker(path: Path, process: subprocess.Popen, timeout: float = 30) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text(encoding="utf-8")
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(f"crash helper exited early ({process.returncode}): {stdout!r} {stderr!r}")
        time.sleep(0.05)
    raise AssertionError("timed out waiting for worker crash marker")


def _launch_crasher(phase: str, operation_id: str, marker: Path, lease_seconds: int = 2) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "tests.order_crash_worker",
            phase,
            operation_id,
            str(marker),
            str(lease_seconds),
        ],
        env=os.environ.copy(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _launch_claim_racer(
    operation_id: str,
    ready_path: Path,
    start_path: Path,
    result_path: Path,
    worker_id: str,
) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "tests.order_claim_worker",
            operation_id,
            str(ready_path),
            str(start_path),
            str(result_path),
            worker_id,
        ],
        env=os.environ.copy(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _kill(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(timeout=5)


def _wait_until_lease_expires(services: OrderTestServices, operation_id: str, timeout: float = 15) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with services.runtime_factory() as session:
            operation = session.get(Operation, operation_id)
            if operation is not None:
                expired = session.scalar(
                    select(func.utc_timestamp() >= operation.lease_until)
                ) if operation.lease_until is not None else True
                if expired:
                    return
        time.sleep(0.1)
    raise AssertionError(f"operation lease did not expire: {operation_id}")


def _order_count(services: OrderTestServices, customer_id: str) -> int:
    with services.order_factory() as session:
        return session.scalar(select(func.count()).select_from(Order).where(Order.customer_id == customer_id)) or 0


def _idempotency_rows(services: OrderTestServices, idempotency_key: str) -> list[IdempotencyRecord]:
    with services.order_factory() as session:
        return session.scalars(
            select(IdempotencyRecord).where(IdempotencyRecord.idempotency_key == idempotency_key)
        ).all()


def _load_operation(services: OrderTestServices, operation_id: str) -> Operation:
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        session.expunge(operation)
        return operation


def _run_recovery(services: OrderTestServices) -> dict[str, int]:
    with services.runtime_factory.begin() as session:
        return recover_expired_work(session)


def _drive_worker_until_terminal(
    services: OrderTestServices,
    operation_id: str,
    *,
    worker_name: str,
    timeout: float = TASK_POLL_TIMEOUT,
) -> Operation:
    worker = _new_worker(services, worker_name)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        operation = _load_operation(services, operation_id)
        if operation.status in {"SUCCEEDED", "FAILED"}:
            return operation
        worker.process_once()
        time.sleep(0.05)
    operation = _load_operation(services, operation_id)
    raise AssertionError(f"operation did not reach a terminal state; status={operation.status}, error={operation.error_json}")


def _assert_stable_identity(services: OrderTestServices, operation_id: str, stable_identity: tuple) -> None:
    operation = _load_operation(services, operation_id)
    assert (operation.operation_id, operation.idempotency_key, operation.arguments_json) == stable_identity


@pytest.mark.order_integration
@pytest.mark.integration
def test_order_http_idempotency_and_parameter_consistency(order_services: OrderTestServices):
    label = uuid4().hex
    payload = _order_payload(label)
    operation_id = str(uuid4())
    idempotency_key = f"direct-order-{label}"
    headers = {
        "Authorization": f"Bearer {os.getenv('ORDER_API_TOKEN', 'order-demo-secret')}",
        "Idempotency-Key": idempotency_key,
        "X-Operation-Id": operation_id,
        "X-Tenant-Id": f"tenant-{label}",
    }

    first = httpx.post(f"{ORDER_SERVICE_URL}/orders", headers=headers, json=payload, timeout=10)
    first.raise_for_status()
    replay = httpx.post(f"{ORDER_SERVICE_URL}/orders", headers=headers, json=payload, timeout=10)
    replay.raise_for_status()
    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.json()["order_id"] == first.json()["order_id"]
    assert replay.headers.get("Idempotency-Replayed") == "true"

    changed = {**payload, "items": [{**payload["items"][0], "unit_price_minor": 1999}]}
    conflict = httpx.post(f"{ORDER_SERVICE_URL}/orders", headers=headers, json=changed, timeout=10)
    assert conflict.status_code == 409

    # The operation ID is also a stable remote identity. It cannot be paired
    # with a second key in the same tenant.
    different_key_headers = {**headers, "Idempotency-Key": f"other-key-{label}"}
    operation_conflict = httpx.post(
        f"{ORDER_SERVICE_URL}/orders", headers=different_key_headers, json=payload, timeout=10
    )
    assert operation_conflict.status_code == 409

    assert _order_count(order_services, payload["customer_id"]) == 1
    records = _idempotency_rows(order_services, idempotency_key)
    assert len(records) == 1
    assert records[0].operation_id == operation_id

    lookup = httpx.get(
        f"{ORDER_SERVICE_URL}/operations/{idempotency_key}",
        headers={
            "Authorization": headers["Authorization"],
            "X-Tenant-Id": headers["X-Tenant-Id"],
        },
        timeout=10,
    )
    lookup.raise_for_status()
    assert lookup.json()["status"] == "SUCCEEDED"
    assert lookup.json()["result"]["order_id"] == first.json()["order_id"]

    # Tenant is part of the idempotency namespace. The same key and operation
    # in another tenant must not reveal or return the first tenant's order.
    other_tenant = f"other-tenant-{label}"
    other_payload = {**payload, "customer_id": f"other-customer-{label}"}
    other_headers = {**headers, "X-Tenant-Id": other_tenant}
    other_order = httpx.post(
        f"{ORDER_SERVICE_URL}/orders", headers=other_headers, json=other_payload, timeout=10
    )
    other_order.raise_for_status()
    assert other_order.json()["order_id"] != first.json()["order_id"]
    assert _order_count(order_services, other_payload["customer_id"]) == 1
    other_lookup = httpx.get(
        f"{ORDER_SERVICE_URL}/operations/{idempotency_key}",
        headers={
            "Authorization": headers["Authorization"],
            "X-Tenant-Id": other_tenant,
        },
        timeout=10,
    )
    other_lookup.raise_for_status()
    assert other_lookup.json()["result"]["order_id"] == other_order.json()["order_id"]


@pytest.mark.order_integration
@pytest.mark.integration
def test_multiple_workers_atomically_claim_one_operation(order_case, tmp_path):
    services, _, operation_id, payload, _ = order_case
    services.redis_client.delete(REDIS_QUEUE)
    start_path = tmp_path / "start-claim-race"
    workers = []
    results = []
    for index in range(2):
        ready_path = tmp_path / f"worker-{index}.ready"
        result_path = tmp_path / f"worker-{index}.json"
        results.append(result_path)
        workers.append(
            _launch_claim_racer(
                operation_id,
                ready_path,
                start_path,
                result_path,
                f"claim-racer-process-{index}",
            )
        )

    try:
        for index, process in enumerate(workers):
            _wait_for_marker(tmp_path / f"worker-{index}.ready", process)
        start_path.write_text("go", encoding="utf-8")
        for process in workers:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                _kill(process)
                raise AssertionError("claim racer process did not finish")
            if process.returncode != 0:
                stdout, stderr = process.communicate(timeout=1)
                raise AssertionError(f"claim racer failed: {stdout!r} {stderr!r}")
    finally:
        for process in workers:
            _kill(process)

    results_json = [json.loads(path.read_text(encoding="utf-8")) for path in results]
    winners = [result for result in results_json if result is not None]
    assert len(winners) == 1
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        attempts = session.scalars(select(Attempt).where(Attempt.operation_id == operation_id)).all()
        assert operation.status == "CLAIMED"
        assert operation.attempt_count == 1
        assert len(attempts) == 1
    assert _order_count(services, payload["customer_id"]) == 0


@pytest.mark.order_integration
@pytest.mark.integration
def test_concurrent_http_replays_create_one_order(order_services: OrderTestServices):
    label = uuid4().hex
    payload = _order_payload(label)
    operation_id = str(uuid4())
    idempotency_key = f"parallel-order-{label}"
    headers = {
        "Authorization": f"Bearer {os.getenv('ORDER_API_TOKEN', 'order-demo-secret')}",
        "Idempotency-Key": idempotency_key,
        "X-Operation-Id": operation_id,
        "X-Tenant-Id": f"tenant-{label}",
    }

    def post_order():
        return httpx.post(f"{ORDER_SERVICE_URL}/orders", headers=headers, json=payload, timeout=20)

    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(lambda _: post_order(), range(8)))

    assert all(response.status_code in {200, 201} for response in responses), [
        (response.status_code, response.text) for response in responses
    ]
    assert sorted(response.status_code for response in responses).count(201) == 1
    assert len({response.json()["order_id"] for response in responses}) == 1
    assert _order_count(order_services, payload["customer_id"]) == 1
    records = _idempotency_rows(order_services, idempotency_key)
    assert len(records) == 1
    assert records[0].operation_id == operation_id


@pytest.mark.order_integration
@pytest.mark.integration
def test_gateway_rejects_bad_credentials_stale_fences_changed_arguments_and_unknown_routes(order_case):
    services, _, operation_id, payload, _ = order_case
    worker = _new_worker(services, "gateway-negative-tests", lease_seconds=30)
    claim = worker.claim_operation(operation_id)
    assert claim is not None
    assert worker._mark_dispatched(claim)
    assert worker._mark_running(claim)

    route = f"{GATEWAY_URL}/v1/tools/order.create/execute"
    gateway_token = os.getenv("TOOL_GATEWAY_SHARED_TOKEN", "local-gateway-token")
    request_body = {
        "operation_id": claim.operation_id,
        "attempt_id": claim.attempt_id,
        "worker_id": claim.worker_id,
        "operation_fencing_token": claim.operation_fencing_token,
        "tenant_id": claim.tenant_id,
        "idempotency_key": claim.idempotency_key,
        "arguments": claim.arguments_json,
    }

    missing_token = httpx.post(route, json=request_body, timeout=10)
    wrong_token = httpx.post(
        route,
        headers={"Authorization": "Bearer invalid-token"},
        json=request_body,
        timeout=10,
    )
    assert missing_token.status_code == 401
    assert wrong_token.status_code == 401

    worker_headers = {"Authorization": f"Bearer {gateway_token}"}
    tampered_arguments = json.loads(json.dumps(request_body))
    tampered_arguments["arguments"]["items"][0]["unit_price_minor"] += 1
    changed = httpx.post(route, headers=worker_headers, json=tampered_arguments, timeout=10)
    assert changed.status_code == 409

    stale_fence = {**request_body, "operation_fencing_token": claim.operation_fencing_token + 1}
    stale = httpx.post(route, headers=worker_headers, json=stale_fence, timeout=10)
    assert stale.status_code == 409

    unknown_tool = httpx.post(
        f"{GATEWAY_URL}/v1/tools/order.delete/execute",
        headers=worker_headers,
        json=request_body,
        timeout=10,
    )
    assert unknown_tool.status_code == 404

    arbitrary_destination = json.loads(json.dumps(request_body))
    arbitrary_destination["arguments"]["destination_url"] = "http://127.0.0.1:1/steal"
    destination_attempt = httpx.post(route, headers=worker_headers, json=arbitrary_destination, timeout=10)
    assert destination_attempt.status_code == 409
    assert _order_count(services, payload["customer_id"]) == 0


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_worker_killed_after_claim_is_safely_reclaimed(order_case, tmp_path):
    services, _, operation_id, payload, stable_identity = order_case
    marker = tmp_path / "claimed.marker"
    process = _launch_crasher("claimed", operation_id, marker, lease_seconds=2)
    try:
        old_attempt_id = _wait_for_marker(marker, process)
    finally:
        _kill(process)

    assert _order_count(services, payload["customer_id"]) == 0
    _wait_until_lease_expires(services, operation_id)
    counts = _run_recovery(services)
    operation = _load_operation(services, operation_id)
    assert counts["claimed"] == 1
    assert operation.status == "PENDING"
    with services.runtime_factory() as session:
        old_attempt = session.get(Attempt, old_attempt_id)
        assert old_attempt is not None and old_attempt.status == "ABANDONED"

    completed = _drive_worker_until_terminal(services, operation_id, worker_name="after-claimed-restart")
    assert completed.status == "SUCCEEDED"
    assert _order_count(services, payload["customer_id"]) == 1
    _assert_stable_identity(services, operation_id, stable_identity)


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_worker_killed_after_dispatched_barrier_reconciles_then_retries_safely(order_case, tmp_path):
    services, _, operation_id, payload, stable_identity = order_case
    marker = tmp_path / "dispatched.marker"
    process = _launch_crasher("dispatched", operation_id, marker, lease_seconds=2)
    try:
        attempt_id = _wait_for_marker(marker, process)
    finally:
        _kill(process)

    assert _order_count(services, payload["customer_id"]) == 0
    _wait_until_lease_expires(services, operation_id)
    counts = _run_recovery(services)
    operation = _load_operation(services, operation_id)
    assert counts["unknown"] == 1
    assert operation.status == "UNKNOWN"
    with services.runtime_factory() as session:
        attempt = session.get(Attempt, attempt_id)
        assert attempt is not None and attempt.status == "UNKNOWN"

    # The new worker first performs durable reconciliation. A 404 is
    # inconclusive by itself, so any resend must retain the same remote key and
    # payload. The order service's independent unique keys provide the final
    # exactly-one order check.
    completed = _drive_worker_until_terminal(services, operation_id, worker_name="safe-retry-worker")
    assert completed.status == "SUCCEEDED"
    assert completed.attempt_count >= 2
    assert completed.dispatched_attempt_count >= 2
    _assert_stable_identity(services, operation_id, stable_identity)
    assert _order_count(services, payload["customer_id"]) == 1
    records = _idempotency_rows(services, stable_identity[1])
    assert len(records) == 1
    assert records[0].operation_id == stable_identity[0]


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
@pytest.mark.parametrize(
    "status_code,response_kind",
    [
        (202, "valid_order"),
        (201, "missing_order"),
        (201, "wrong_operation"),
    ],
)
def test_unconfirmed_or_mismatched_order_response_stays_unknown(order_case, status_code, response_kind):
    services, _, operation_id, _, _ = order_case
    worker = _new_worker(services, f"invalid-order-response-{response_kind}", lease_seconds=30)
    claim = worker.claim_operation(operation_id)
    assert claim is not None
    assert worker._mark_dispatched(claim)
    assert worker._mark_running(claim)

    if response_kind == "missing_order":
        payload = {}
    else:
        arguments = claim.arguments_json
        expected_total = sum(item["quantity"] * item["unit_price_minor"] for item in arguments["items"])
        payload = {
            "order_id": str(uuid4()),
            "operation_id": claim.operation_id if response_kind == "valid_order" else str(uuid4()),
            "customer_id": arguments["customer_id"],
            "currency": arguments["currency"],
            "total_minor": expected_total,
            "status": "CREATED",
            "items": [
                {
                    **item,
                    "line_total_minor": item["quantity"] * item["unit_price_minor"],
                }
                for item in arguments["items"]
            ],
            "created_at": "2026-12-11T00:00:00",
        }

    result = worker._persist_result(claim, status_code, payload, None)
    assert result == "UNKNOWN"
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        attempt = session.get(Attempt, claim.attempt_id)
        assert operation.status == "UNKNOWN"
        assert operation.result_json is None
        assert operation.error_json is not None
        assert attempt.status == "UNKNOWN"
    assert _order_count(services, claim.arguments_json["customer_id"]) == 0


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_worker_killed_after_remote_commit_reconciles_without_second_order(order_case, tmp_path):
    services, task_id, operation_id, payload, stable_identity = order_case
    marker = tmp_path / "remote-committed.marker"
    process = _launch_crasher("after_remote_response", operation_id, marker, lease_seconds=2)
    try:
        attempt_id = _wait_for_marker(marker, process, timeout=45)
    finally:
        _kill(process)

    # The helper writes this marker only after the real HTTP response arrived,
    # immediately before the Runtime's MySQL result transaction.
    assert _order_count(services, payload["customer_id"]) == 1
    assert len(_idempotency_rows(services, stable_identity[1])) == 1
    _wait_until_lease_expires(services, operation_id)
    counts = _run_recovery(services)
    assert counts["unknown"] == 1
    assert _load_operation(services, operation_id).status == "UNKNOWN"

    # Restart the actual Runtime Worker entry point in a fresh OS process. It
    # must load the UNKNOWN row, query the real order service and persist the
    # already-committed order without a second POST.
    restarted_runtime = subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        env=os.environ.copy(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + TASK_POLL_TIMEOUT
        while time.monotonic() < deadline and _load_operation(services, operation_id).status != "SUCCEEDED":
            if restarted_runtime.poll() is not None:
                stdout, stderr = restarted_runtime.communicate(timeout=1)
                raise AssertionError(
                    f"restarted Runtime Worker exited ({restarted_runtime.returncode}): {stdout!r} {stderr!r}"
                )
            time.sleep(0.1)
    finally:
        _kill(restarted_runtime)

    operation = _load_operation(services, operation_id)
    assert operation.status == "SUCCEEDED"
    assert operation.attempt_count == 1
    assert operation.result_json["order_id"]
    assert _order_count(services, payload["customer_id"]) == 1
    _assert_stable_identity(services, operation_id, stable_identity)
    with services.runtime_factory() as session:
        attempt = session.get(Attempt, attempt_id)
        assert attempt is not None and attempt.status == "UNKNOWN"

    with services.runtime_factory() as session:
        operations = session.scalars(select(Operation).where(Operation.task_id == task_id)).all()
        task = session.get(Task, task_id)
        assert len(operations) == 1
        assert task.status == "COMPLETED"
    assert _order_count(services, payload["customer_id"]) == 1


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_old_worker_fence_blocks_writes_after_lease_expiry(order_case):
    services, _, operation_id, payload, stable_identity = order_case
    old_worker = _new_worker(services, "old-fenced-worker", lease_seconds=30)
    old_claim = old_worker.claim_operation(operation_id)
    assert old_claim is not None

    with services.runtime_factory.begin() as session:
        session.execute(
            update(Operation)
            .where(Operation.operation_id == operation_id)
            .values(lease_until=func.timestampadd(text("SECOND"), -1, func.utc_timestamp()))
        )
    counts = _run_recovery(services)
    assert counts["claimed"] == 1

    new_worker = _new_worker(services, "new-fenced-worker", lease_seconds=30)
    new_claim = new_worker.claim_operation(operation_id)
    assert new_claim is not None
    assert new_claim.operation_fencing_token > old_claim.operation_fencing_token
    assert old_worker._mark_dispatched(old_claim) is False

    assert new_worker._execute(new_claim) == "SUCCEEDED"
    completed_before = _load_operation(services, operation_id)
    stale_payload = {"order_id": "00000000-0000-0000-0000-000000000000"}
    old_worker._persist_result(old_claim, 201, stale_payload, None)
    completed_after = _load_operation(services, operation_id)

    assert completed_after.status == "SUCCEEDED"
    assert completed_after.result_json == completed_before.result_json
    assert completed_after.result_json["order_id"] != stale_payload["order_id"]
    _assert_stable_identity(services, operation_id, stable_identity)
    assert _order_count(services, payload["customer_id"]) == 1


@pytest.mark.order_integration
@pytest.mark.integration
def test_redis_message_loss_and_duplicate_delivery_use_mysql_recovery(order_case):
    services, _, operation_id, payload, stable_identity = order_case
    worker = _new_worker(services, "redis-loss-duplicate-worker", lease_seconds=30)

    assert worker.publish_one() is True
    with services.runtime_factory() as session:
        event = session.scalar(select(OutboxEvent).where(OutboxEvent.operation_id == operation_id))
        assert event is not None and event.status == "PUBLISHED"

    # Lose the Redis wakeup entirely: the worker must still discover the
    # PENDING Operation from MySQL. This tests the scanner/query fallback.
    services.redis_client.delete(REDIS_QUEUE)
    worker.process_once()
    assert _load_operation(services, operation_id).status == "SUCCEEDED"

    # Duplicate delivery is also harmless. The operation claim is atomic and
    # the completed state makes both duplicate notifications no-ops.
    with services.runtime_factory() as session:
        event = session.scalar(select(OutboxEvent).where(OutboxEvent.operation_id == operation_id))
        assert event is not None
        notification = json.dumps({"event_id": event.event_id, "operation_id": operation_id, "generation": event.generation})
    services.redis_client.lpush(REDIS_QUEUE, notification, notification)
    worker.process_once()
    worker.process_once()

    assert _order_count(services, payload["customer_id"]) == 1
    assert len(_idempotency_rows(services, stable_identity[1])) == 1
    _assert_stable_identity(services, operation_id, stable_identity)


@pytest.mark.parametrize("detail", ["Not Found", {"code": "ORDER_NOT_FOUND", "tenant_id": "other", "idempotency_key": "other"}])
def test_unrelated_404_is_not_order_absence(monkeypatch, detail):
    from app import tool_gateway

    request = tool_gateway.GatewayRequest(
        operation_id=str(uuid4()), attempt_id=str(uuid4()), worker_id="worker",
        operation_fencing_token=3, tenant_id="default", idempotency_key="order-1",
        arguments=_order_payload("missing"),
    )
    monkeypatch.setattr(tool_gateway, "_authorize_request", lambda *args, **kwargs: None)
    monkeypatch.setattr(tool_gateway, "_order_service_request", lambda *args, **kwargs: (404, {"detail": detail}))
    response = tool_gateway.reconcile_tool("order.create", request)
    assert response.status_code == 404
