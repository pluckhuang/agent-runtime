"""MySQL-backed protocol tests for external asynchronous tool workers."""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import redis
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.models import Attempt, Operation, utcnow
from examples.order_service.models import AsyncOrderRequest, Order
from app.recovery import recover_expired_work
from examples.order_worker import AsyncCreateOrderInput


API_URL = os.getenv("ORDER_RUNTIME_API_URL", "http://test-api:8000")
WORKER_TOKEN = os.getenv("RUNTIME_WORKER_TOKEN", "local-worker-token")
TOOL_NAME = "order.create_async"
TOOL_VERSION = "1"
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_BASE_URL", "http://order-service:8005")


def _headers(*, call_key: str | None = None) -> dict[str, str]:
    values = {"X-Tenant-Id": "default"}
    if call_key is not None:
        values["Idempotency-Key"] = call_key
    return values


def _worker_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {WORKER_TOKEN}"} if WORKER_TOKEN else {}


def _register(
    worker_id: str,
    *,
    version: str = TOOL_VERSION,
    input_schema: dict | None = None,
    base_url: str = API_URL,
) -> None:
    response = httpx.post(
        f"{base_url}/v2/workers/register",
        headers=_worker_headers(),
        json={
            "worker_id": worker_id,
            "tools": [
                {
                    "name": TOOL_NAME,
                    "version": version,
                    "input_schema": input_schema or AsyncCreateOrderInput.model_json_schema(),
                }
            ],
        },
        timeout=15,
    )
    assert response.status_code == 200, response.text


def _arguments(label: str, *, currency: str = "USD") -> dict:
    return {
        "business_order_number": f"async-{label}",
        "customer_id": f"customer-{label}",
        "currency": currency,
        "items": [{"sku": f"sku-{label}", "quantity": 1, "unit_price_minor": 1299}],
    }


def _submit(
    label: str,
    *,
    currency: str = "USD",
    version: str = TOOL_VERSION,
    call_key: str | None = None,
    base_url: str = API_URL,
) -> tuple[str, dict]:
    call_key = call_key or f"async-call-{label}-{uuid4()}"
    response = httpx.post(
        f"{base_url}/v2/tool-calls",
        headers=_headers(call_key=call_key),
        json={"tool": TOOL_NAME, "version": version, "arguments": _arguments(label, currency=currency)},
        timeout=15,
    )
    assert response.status_code == 202, (response.status_code, response.text)
    return response.json()["operation_id"], _arguments(label, currency=currency)


def _claim(worker_id: str, *, version: str = TOOL_VERSION) -> dict | None:
    response = httpx.post(
        f"{API_URL}/v2/workers/claim",
        headers=_worker_headers(),
        json={"worker_id": worker_id, "wait_seconds": 1, "tools": [{"name": TOOL_NAME, "version": version}]},
        timeout=15,
    )
    response.raise_for_status()
    return response.json()["work"]


def _identity(work: dict) -> dict:
    return {
        "operation_id": work["operation_id"],
        "attempt_id": work["attempt_id"],
        "worker_id": work["worker_id"],
        "operation_fencing_token": work["operation_fencing_token"],
        "task_fencing_token": work["task_fencing_token"],
    }


def _post_work(path: str, work: dict, **extra) -> httpx.Response:
    return httpx.post(
        f"{API_URL}/v2/workers/{path}",
        headers=_worker_headers(),
        json={**_identity(work), **extra},
        timeout=15,
    )


def _dispatch(work: dict) -> None:
    response = _post_work("dispatched", work)
    assert response.status_code == 200, response.text


def _set_query_ready(services, operation_id: str) -> None:
    # Keep the test deterministic while using MySQL's real claim transaction.
    with services.runtime_factory.begin() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        operation.reconcile_after = utcnow() - timedelta(seconds=2)


def _operation(services, operation_id: str) -> Operation:
    with services.runtime_factory() as session:
        value = session.get(Operation, operation_id)
        assert value is not None
        session.expunge(value)
        return value


def _delete_operation_task(services, operation_id: str) -> None:
    with services.runtime_factory.begin() as session:
        operation = session.get(Operation, operation_id)
        if operation is not None:
            session.delete(operation.task)


def _status(operation_id: str, *, base_url: str = API_URL) -> dict:
    response = httpx.get(f"{base_url}/v2/tool-calls/{operation_id}", timeout=10)
    response.raise_for_status()
    return response.json()


@pytest.fixture(scope="module")
def async_worker_services():
    if os.getenv("RUN_ORDER_INTEGRATION") != "1":
        pytest.skip("start the isolated order-tests Compose profile to use MySQL and HTTP services")
    runtime_url = os.getenv("DATABASE_URL")
    order_url = os.getenv("ORDER_DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")
    if not runtime_url or not order_url or not redis_url:
        pytest.fail("DATABASE_URL, ORDER_DATABASE_URL, and REDIS_URL are required")

    runtime_engine = create_engine(runtime_url, pool_pre_ping=True)
    order_engine = create_engine(order_url, pool_pre_ping=True)
    redis_client = redis.Redis.from_url(redis_url, decode_responses=True)
    services = type("AsyncWorkerServices", (), {})()
    services.runtime_factory = sessionmaker(bind=runtime_engine, expire_on_commit=False, autoflush=False)
    services.order_factory = sessionmaker(bind=order_engine, expire_on_commit=False, autoflush=False)
    services.redis_client = redis_client
    try:
        yield services
    finally:
        redis_client.close()
        runtime_engine.dispose()
        order_engine.dispose()


@pytest.mark.order_integration
def test_runtime_keeps_pending_and_unknown_calls_in_query_phase(async_worker_services):
    services = async_worker_services
    worker_id = f"protocol-worker-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"protocol-{uuid4().hex}")
    try:
        execute = _claim(worker_id)
        assert execute is not None and execute["phase"] == "execute"
        _dispatch(execute)
        accepted = _post_work(
            "result",
            execute,
            state="PENDING",
            query_context={"business_order_number": execute["arguments"]["business_order_number"]},
            next_poll_seconds=1,
        )
        assert accepted.status_code == 200, accepted.text
        assert accepted.json()["status"] == "AWAITING_RESULT"
        assert _operation(services, operation_id).status == "AWAITING_RESULT"

        _set_query_ready(services, operation_id)
        query = _claim(worker_id)
        assert query is not None and query["phase"] == "query"
        assert query["query_context"] == {
            "business_order_number": execute["arguments"]["business_order_number"]
        }
        _dispatch(query)
        still_pending = _post_work(
            "result",
            query,
            state="PENDING",
            next_poll_seconds=1,
        )
        assert still_pending.status_code == 200, still_pending.text
        assert still_pending.json()["status"] == "AWAITING_RESULT"

        _set_query_ready(services, operation_id)
        unknown_query = _claim(worker_id)
        assert unknown_query is not None and unknown_query["phase"] == "query"
        assert unknown_query["query_context"] == {
            "business_order_number": execute["arguments"]["business_order_number"]
        }
        _dispatch(unknown_query)
        unknown = _post_work(
            "result",
            unknown_query,
            state="UNKNOWN",
            error={"code": "NOT_VISIBLE_YET"},
            query_context=unknown_query["query_context"],
            next_poll_seconds=1,
        )
        assert unknown.status_code == 200, unknown.text
        assert unknown.json()["status"] == "UNKNOWN"
        assert _operation(services, operation_id).status == "UNKNOWN"

        _set_query_ready(services, operation_id)
        resume_query = _claim(worker_id)
        assert resume_query is not None and resume_query["phase"] == "query"
        _dispatch(resume_query)
        success = _post_work(
            "result",
            resume_query,
            state="SUCCEEDED",
            result={"order_id": "already-created"},
        )
        assert success.status_code == 200, success.text
        assert _status(operation_id)["status"] == "SUCCEEDED"
        # The Runtime must never return to the execute phase after acceptance.
        assert _operation(services, operation_id).dispatched_attempt_count == 1
    finally:
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_query_handler_can_report_business_failure(async_worker_services):
    services = async_worker_services
    worker_id = f"failure-query-worker-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"failure-{uuid4().hex}")
    try:
        execute = _claim(worker_id)
        assert execute is not None and execute["phase"] == "execute"
        _dispatch(execute)
        accepted = _post_work("result", execute, state="PENDING", query_context={"ticket": "req-1"}, next_poll_seconds=1)
        assert accepted.status_code == 200, accepted.text
        _set_query_ready(services, operation_id)

        query = _claim(worker_id)
        assert query is not None and query["phase"] == "query"
        _dispatch(query)
        failed = _post_work(
            "result",
            query,
            state="FAILED",
            error={"code": "ORDER_REJECTED", "message": "Unsupported currency"},
        )
        assert failed.status_code == 200, failed.text
        state = _status(operation_id)
        assert state["status"] == "FAILED"
        assert state["error"]["code"] == "ORDER_REJECTED"
        assert _operation(services, operation_id).dispatched_attempt_count == 1
    finally:
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
@pytest.mark.recovery
def test_stale_worker_result_is_rejected_after_query_lease_fences_it(async_worker_services):
    services = async_worker_services
    first_worker = f"old-worker-{uuid4()}"
    second_worker = f"new-worker-{uuid4()}"
    _register(first_worker)
    _register(second_worker)
    operation_id, _ = _submit(f"fencing-{uuid4().hex}")
    try:
        old = _claim(first_worker)
        assert old is not None and old["phase"] == "execute"
        _dispatch(old)
        accepted = _post_work("result", old, state="PENDING", query_context={"request": "r"}, next_poll_seconds=1)
        assert accepted.status_code == 200, accepted.text

        with services.runtime_factory.begin() as session:
            operation = session.get(Operation, operation_id)
            assert operation is not None
            operation.reconcile_after = utcnow() - timedelta(seconds=2)
        query = _claim(first_worker)
        assert query is not None and query["phase"] == "query"
        _dispatch(query)
        with services.runtime_factory.begin() as session:
            operation = session.get(Operation, operation_id)
            assert operation is not None
            operation.lease_until = utcnow() - timedelta(seconds=2)

        with services.runtime_factory.begin() as session:
            counts = recover_expired_work(session)
        assert counts["reconciling"] >= 1
        _set_query_ready(services, operation_id)
        current = _claim(second_worker)
        assert current is not None and current["phase"] == "query"
        _dispatch(current)
        assert current["operation_fencing_token"] > query["operation_fencing_token"]

        stale = _post_work(
            "result",
            query,
            state="SUCCEEDED",
            result={"order_id": "late"},
        )
        assert stale.status_code == 409, stale.text
    finally:
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_two_registered_worker_processes_compete_for_one_operation(async_worker_services, tmp_path):
    services = async_worker_services
    workers = [f"race-worker-{index}-{uuid4()}" for index in range(2)]
    for worker_id in workers:
        _register(worker_id)
    operation_id, args = _submit(f"race-{uuid4().hex}")
    ready_paths = [tmp_path / f"race-{index}.ready" for index in range(2)]
    result_paths = [tmp_path / f"race-{index}.json" for index in range(2)]
    start_path = tmp_path / "race.start"
    processes = []
    try:
        for index, worker_id in enumerate(workers):
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "tests.async_claim_once",
                    worker_id,
                    str(ready_paths[index]),
                    str(start_path),
                    str(result_paths[index]),
                ],
                env=os.environ.copy(),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            processes.append(process)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not all(path.exists() for path in ready_paths):
            if any(process.poll() is not None for process in processes):
                raise AssertionError("claim racer exited before the barrier")
            time.sleep(0.02)
        assert all(path.exists() for path in ready_paths), "claim racers did not reach barrier"
        start_path.write_text("go", encoding="utf-8")
        for process in processes:
            process.wait(timeout=20)
            if process.returncode != 0:
                stdout, stderr = process.communicate(timeout=1)
                raise AssertionError(f"claim racer failed: {stdout!r} {stderr!r}")
        claims = [json.loads(path.read_text(encoding="utf-8")) for path in result_paths]
        winners = [claim for claim in claims if claim is not None]
        assert len(winners) == 1
        assert winners[0]["operation_id"] == operation_id
        assert winners[0]["arguments"] == args
        with services.runtime_factory() as session:
            attempts = session.scalars(select(Attempt).where(Attempt.operation_id == operation_id)).all()
            assert len(attempts) == 1
            assert session.get(Operation, operation_id).status == "CLAIMED"
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_call_replay_keeps_the_registered_immutable_tool_version(async_worker_services):
    """A replay targets its original contract version and rejects a version swap."""
    services = async_worker_services
    first_worker = f"version-one-worker-{uuid4()}"
    second_worker = f"version-two-worker-{uuid4()}"
    _register(first_worker, version="1")
    _register(second_worker, version="2")
    label = f"version-{uuid4().hex}"
    arguments = _arguments(label)
    call_key = f"versioned-call-{uuid4()}"

    first = httpx.post(
        f"{API_URL}/v2/tool-calls",
        headers=_headers(call_key=call_key),
        json={"tool": TOOL_NAME, "version": "1", "arguments": arguments},
        timeout=15,
    )
    assert first.status_code == 202, first.text
    operation_id = first.json()["operation_id"]
    try:
        replay = httpx.post(
            f"{API_URL}/v2/tool-calls",
            headers=_headers(call_key=call_key),
            json={"tool": TOOL_NAME, "version": "1", "arguments": arguments},
            timeout=15,
        )
        assert replay.status_code == 202, replay.text
        assert replay.json()["operation_id"] == operation_id

        changed_version = httpx.post(
            f"{API_URL}/v2/tool-calls",
            headers=_headers(call_key=call_key),
            json={"tool": TOOL_NAME, "version": "2", "arguments": arguments},
            timeout=15,
        )
        assert changed_version.status_code == 409, changed_version.text

        with services.runtime_factory() as session:
            operation = session.get(Operation, operation_id)
            assert operation is not None
            assert operation.task.manifest_json["tools"] == [{"tool_id": TOOL_NAME, "version": "1"}]

        # A worker that only has v2 code cannot pick an operation pinned to v1.
        assert _claim(second_worker, version="2") is None
        claimed = _claim(first_worker, version="1")
        assert claimed is not None
        assert claimed["version"] == "1"
    finally:
        _delete_operation_task(services, operation_id)


def _order_headers() -> dict[str, str]:
    values = {"X-Tenant-Id": "default"}
    token = os.getenv("ORDER_API_TOKEN", "local-order-token")
    if token:
        values["Authorization"] = f"Bearer {token}"
    return values


def _order_state(number: str) -> dict | None:
    response = httpx.get(
        f"{ORDER_SERVICE_URL}/async/orders/by-number",
        params={"business_order_number": number},
        headers=_order_headers(),
        timeout=10,
    )
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.json()


def _wait_for_file(path: Path, process: subprocess.Popen, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(f"business worker exited before request acceptance: {stdout!r} {stderr!r}")
        time.sleep(0.025)
    raise AssertionError("timed out waiting for the order service acceptance marker")


def _launch_order_worker(worker_id: str, *, runtime_url: str = API_URL, block_marker: Path | None = None):
    env = os.environ.copy()
    env.update(
        {
            "RUNTIME_BASE_URL": runtime_url,
            "RUNTIME_WORKER_ID": worker_id,
            "ORDER_SERVICE_BASE_URL": ORDER_SERVICE_URL,
            "ORDER_API_TOKEN": os.getenv("ORDER_API_TOKEN", "local-order-token"),
            "ORDER_TENANT_ID": "default",
        }
    )
    if WORKER_TOKEN:
        env["RUNTIME_WORKER_TOKEN"] = WORKER_TOKEN
    if block_marker is not None:
        env["BLOCK_AFTER_SUBMIT_MARKER"] = str(block_marker)
    else:
        env.pop("BLOCK_AFTER_SUBMIT_MARKER", None)
    return subprocess.Popen(
        [sys.executable, "-m", "tests.async_order_worker_process"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _terminate(process: subprocess.Popen, *, kill: bool = False) -> None:
    if process.poll() is None:
        if kill:
            process.kill()
        else:
            process.terminate()
    process.wait(timeout=10)


def _wait_for_order_status(number: str, expected: str, timeout: float = 40) -> dict:
    deadline = time.monotonic() + timeout
    last_state = None
    while time.monotonic() < deadline:
        last_state = _order_state(number)
        if last_state and last_state.get("status") == expected:
            return last_state
        time.sleep(0.05)
    raise AssertionError(f"order request did not reach {expected}; last state={last_state}")


def _start_fresh_runtime_api() -> tuple[subprocess.Popen, str]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    base_url = f"http://127.0.0.1:{port}"
    process = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.api:app", "--host", "127.0.0.1", "--port", str(port)],
        env=os.environ.copy(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate(timeout=1)
            raise AssertionError(f"fresh Runtime API exited: {stdout!r} {stderr!r}")
        try:
            response = httpx.get(f"{base_url}/health", timeout=1)
            if response.status_code == 200:
                return process, base_url
        except httpx.TransportError:
            pass
        time.sleep(0.05)
    _terminate(process, kill=True)
    raise AssertionError("fresh Runtime API did not become healthy")


@pytest.mark.order_integration
@pytest.mark.recovery
def test_real_order_submit_worker_sigkill_runtime_restart_then_query_only(async_worker_services, tmp_path):
    """Crash after the real HTTP accept; recover from MySQL using query only.

    The asynchronous order endpoint has no Idempotency-Key header. The worker
    sends once, then dies before reporting acceptance to Runtime. A fresh
    Runtime API process and fresh Worker query the pre-known business number.
    """
    services = async_worker_services
    label = uuid4().hex
    worker_id = f"crash-after-order-accept-{label}"
    business_number = f"async-order-{label}"
    arguments = _arguments(label)
    arguments["business_order_number"] = business_number
    runtime_a, runtime_a_url = _start_fresh_runtime_api()
    runtime_b = None
    operation_id = None
    worker = None
    recovery_worker = None
    try:
        _register(worker_id, base_url=runtime_a_url)
        call_key = f"external-agent-call-{label}"
        submitted = httpx.post(
            f"{runtime_a_url}/v2/tool-calls",
            headers=_headers(call_key=call_key),
            json={"tool": TOOL_NAME, "version": TOOL_VERSION, "arguments": arguments},
            timeout=15,
        )
        assert submitted.status_code == 202, submitted.text
        operation_id = submitted.json()["operation_id"]
        marker = tmp_path / "accepted.marker"
        worker = _launch_order_worker(worker_id, runtime_url=runtime_a_url, block_marker=marker)
        _wait_for_file(marker, worker)
        request_state = _order_state(business_number)
        assert request_state is not None
        assert request_state["status"] in {"PENDING", "CREATED"}
        assert request_state["submission_count"] == 1

        # SIGKILL the independent worker after the HTTP 202 response and before
        # ToolWorker can commit PENDING to Runtime.
        _terminate(worker, kill=True)
        _wait_for_order_status(business_number, "CREATED")
        # Expire the API A worker's lease in MySQL, then kill the process that
        # accepted the call. API B's background scanner must recover
        # this operation before a Worker can claim it as query work.
        with services.runtime_factory.begin() as session:
            operation = session.get(Operation, operation_id)
            assert operation is not None
            assert operation.status == "DISPATCHED"
            operation.lease_until = utcnow() - timedelta(seconds=2)
        _terminate(runtime_a, kill=True)
        runtime_b, runtime_b_url = _start_fresh_runtime_api()
        recovered_worker_id = f"after-runtime-restart-{label}"
        recovery_worker = _launch_order_worker(recovered_worker_id, runtime_url=runtime_b_url)
        deadline = time.monotonic() + 40
        final_state = None
        while time.monotonic() < deadline:
            final_state = httpx.get(f"{runtime_b_url}/v2/tool-calls/{operation_id}", timeout=5).json()
            if final_state["status"] in {"SUCCEEDED", "FAILED"}:
                break
            time.sleep(0.05)
        assert final_state is not None and final_state["status"] == "SUCCEEDED", final_state
        assert final_state["result"]["operation_id"] == operation_id
        assert final_state["result"]["status"] == "CREATED"

        persisted_order = _wait_for_order_status(business_number, "CREATED")
        assert persisted_order["submission_count"] == 1
        with services.order_factory() as session:
            request = session.scalar(
                select(AsyncOrderRequest).where(
                    AsyncOrderRequest.tenant_id == "default",
                    AsyncOrderRequest.business_order_number == business_number,
                )
            )
            assert request is not None
            assert request.operation_id == operation_id
            assert request.submission_count == 1
            assert session.scalar(select(func.count()).select_from(Order).where(Order.operation_id == operation_id)) == 1

        with services.runtime_factory() as session:
            operation = session.get(Operation, operation_id)
            attempts = session.scalars(
                select(Attempt).where(Attempt.operation_id == operation_id).order_by(Attempt.attempt_no)
            ).all()
            assert operation is not None
            assert operation.dispatched_attempt_count == 1
            assert operation.attempt_count >= 2
            assert [attempt.response_json["phase"] for attempt in attempts] == ["execute", "query"]
            assert [attempt.status for attempt in attempts] == ["UNKNOWN", "SUCCEEDED"]
    finally:
        if recovery_worker is not None:
            _terminate(recovery_worker)
        if runtime_b is not None:
            _terminate(runtime_b)
        _terminate(runtime_a, kill=True)
        if worker is not None and worker.poll() is None:
            _terminate(worker, kill=True)
        if operation_id is not None:
            _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_real_order_query_maps_final_business_failure(async_worker_services):
    """The business query decides that a persisted order request failed."""
    services = async_worker_services
    label = uuid4().hex
    worker_id = f"query-business-failure-{label}"
    _register(worker_id)
    operation_id, arguments = _submit(f"failed-{label}", currency="JPY")
    process = _launch_order_worker(worker_id)
    try:
        deadline = time.monotonic() + 45
        final_state = None
        while time.monotonic() < deadline:
            final_state = _status(operation_id)
            if final_state["status"] in {"SUCCEEDED", "FAILED"}:
                break
            time.sleep(0.05)
        assert final_state is not None and final_state["status"] == "FAILED", final_state
        service_state = _wait_for_order_status(arguments["business_order_number"], "FAILED")
        assert service_state["error"]["code"] == "UNSUPPORTED_CURRENCY"
        assert service_state["submission_count"] == 1
        with services.order_factory() as session:
            assert session.scalar(
                select(func.count()).select_from(AsyncOrderRequest).where(
                    AsyncOrderRequest.business_order_number == arguments["business_order_number"]
                )
            ) == 1
            assert session.scalar(select(func.count()).select_from(Order).where(Order.operation_id == operation_id)) == 0
        assert _operation(services, operation_id).dispatched_attempt_count == 1
    finally:
        _terminate(process, kill=True)
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_business_number_deduplicates_repeated_submission_and_rejects_reuse(async_worker_services):
    """Downstream request counts and business outcomes are independently observable."""
    key = uuid4().hex
    args = _arguments(key)
    operation_id = str(uuid4())
    headers = {
        "Authorization": "Bearer " + os.environ["ORDER_API_TOKEN"],
        "X-Tenant-Id": "default",
        "X-Operation-Id": operation_id,
    }
    url = f"{ORDER_SERVICE_URL}/async/orders"
    with httpx.Client(headers=headers, timeout=10) as client:
        first = client.post(url, json=args)
        assert first.status_code == 202
        second = client.post(url, json=args)
        assert second.status_code == 202
        assert second.json()["submission_count"] == 2
        assert client.post(url, json={**args, "customer_id": "different"}).status_code == 409
        assert client.post(url, json=args, headers={"X-Operation-Id": str(uuid4())}).status_code == 409
    final = _wait_for_order_status(args["business_order_number"], "CREATED")
    assert final["operation_id"] == operation_id and final["submission_count"] == 2
    with async_worker_services.order_factory() as session:
        assert (
            session.scalar(select(func.count()).select_from(Order).where(Order.operation_id == operation_id))
            == 1
        )
