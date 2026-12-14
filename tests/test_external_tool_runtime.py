"""Black-box Runtime API and real order-service recovery tests.

MySQL stores the Runtime records, Redis only wakes workers,
and the existing order service remains the remote system of record.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.models import Operation, OutboxEvent, Task
from app.order_service.models import IdempotencyRecord, Order
from app.recovery import recover_expired_work
from tests.default_tools import (
    callback,
    claim_tool,
    expire_lease,
    run_next,
)

API_URL = os.getenv("ORDER_RUNTIME_API_URL", "http://test-api:8000")
BUSINESS_URL = os.getenv("BUSINESS_BASE_URL", "http://mock-business:8003")
TASK_POLL_TIMEOUT = float(os.getenv("ORDER_TEST_TIMEOUT_SECONDS", "90"))


@dataclass(frozen=True)
class ExternalToolServices:
    runtime_factory: sessionmaker
    order_factory: sessionmaker


@pytest.fixture(scope="session")
def external_tool_services() -> ExternalToolServices:
    if os.getenv("RUN_ORDER_INTEGRATION") != "1":
        pytest.skip("start the isolated Compose order-tests profile to use MySQL, Redis, and HTTP services")

    runtime_url = os.getenv("DATABASE_URL")
    order_url = os.getenv("ORDER_DATABASE_URL")
    if not runtime_url or not order_url:
        pytest.fail("DATABASE_URL and ORDER_DATABASE_URL are required")

    runtime_engine = create_engine(runtime_url, pool_pre_ping=True)
    order_engine = create_engine(order_url, pool_pre_ping=True)
    try:
        yield ExternalToolServices(
            runtime_factory=sessionmaker(bind=runtime_engine, expire_on_commit=False, autoflush=False),
            order_factory=sessionmaker(bind=order_engine, expire_on_commit=False, autoflush=False),
        )
    finally:
        runtime_engine.dispose()
        order_engine.dispose()


def _order_payload(label: str) -> dict:
    return {
        "customer_id": f"external-customer-{label}",
        "currency": "USD",
        "items": [{"sku": f"external-sku-{label}", "quantity": 2, "unit_price_minor": 1299}],
    }


def _submit_call(payload: dict, call_key: str | None = None) -> httpx.Response:
    return _submit_tool_call("order.create", payload, call_key)


def _submit_tool_call(tool_name: str, arguments: dict, call_key: str | None = None) -> httpx.Response:
    return httpx.post(
        f"{API_URL}/v2/tool-calls",
        headers={"Idempotency-Key": call_key or f"external-call-{uuid4()}", "X-Tenant-Id": "default"},
        json={"tool": tool_name, "version": "1", "arguments": arguments},
        timeout=15,
    )


def _start_call(services: ExternalToolServices, label: str, request=None):
    payload = _order_payload(label)
    call_key = f"external-call-{label}-{uuid4()}"
    response = _submit_call(payload, call_key)
    assert response.status_code == 202, (response.status_code, response.text)
    data = response.json()
    assert data.get("operation_id")
    assert data.get("task_id")
    operation_id = data["operation_id"]
    task_id = data["task_id"]
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        stable_identity = (
            operation.operation_id,
            operation.idempotency_key,
            dict(operation.arguments_json),
            operation.task_id,
        )
    if request is not None:
        request.addfinalizer(lambda: _delete_task(services, task_id))
    return task_id, operation_id, payload, call_key, stable_identity


def _delete_task(services: ExternalToolServices, task_id: str) -> None:
    with services.runtime_factory.begin() as session:
        task = session.get(Task, task_id)
        if task is not None:
            session.delete(task)


def _load_operation(services: ExternalToolServices, operation_id: str) -> Operation:
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        session.expunge(operation)
        return operation


def _run_recovery(services: ExternalToolServices) -> dict[str, int]:
    with services.runtime_factory.begin() as session:
        return recover_expired_work(session)


def _drive_worker_until_terminal(
    services: ExternalToolServices,
    operation_id: str,
    worker_id: str,
    timeout: float = TASK_POLL_TIMEOUT,
) -> Operation:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        operation = _load_operation(services, operation_id)
        if operation.status in {"SUCCEEDED", "FAILED"}:
            return operation
        run_next(operation.tool_name, worker_id)
        time.sleep(0.05)
    operation = _load_operation(services, operation_id)
    raise AssertionError(f"operation did not finish: {operation.status}, error={operation.error_json}")


def _order_count(services: ExternalToolServices, customer_id: str) -> int:
    with services.order_factory() as session:
        return session.scalar(select(func.count()).select_from(Order).where(Order.customer_id == customer_id)) or 0


def _idempotency_rows(services: ExternalToolServices, key: str) -> list[IdempotencyRecord]:
    with services.order_factory() as session:
        return session.scalars(select(IdempotencyRecord).where(IdempotencyRecord.idempotency_key == key)).all()


def _assert_stable_identity(services: ExternalToolServices, operation_id: str, stable_identity: tuple) -> None:
    operation = _load_operation(services, operation_id)
    assert (
        operation.operation_id,
        operation.idempotency_key,
        operation.arguments_json,
        operation.task_id,
    ) == stable_identity


@pytest.mark.order_integration
@pytest.mark.integration
def test_external_api_is_idempotent_and_persists_runtime_records(external_tool_services, request):
    services = external_tool_services
    label = uuid4().hex
    payload = _order_payload(label)
    call_key = f"external-idem-{label}"
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(lambda _: _submit_call(payload, call_key), range(8)))
    assert all(response.status_code == 202 for response in responses), [
        (response.status_code, response.text) for response in responses
    ]
    operation_ids = {response.json()["operation_id"] for response in responses}
    task_ids = {response.json()["task_id"] for response in responses}
    assert len(operation_ids) == len(task_ids) == 1

    changed = {**payload, "items": [{**payload["items"][0], "unit_price_minor": 4099}]}
    conflict = _submit_call(changed, call_key)
    assert conflict.status_code == 409, (conflict.status_code, conflict.text)

    operation_id = operation_ids.pop()
    task_id = task_ids.pop()
    request.addfinalizer(lambda: _delete_task(services, task_id))
    with services.runtime_factory() as session:
        task = session.get(Task, task_id)
        operation = session.get(Operation, operation_id)
        outbox = session.scalars(select(OutboxEvent).where(OutboxEvent.operation_id == operation_id)).all()
        assert task is not None
        assert task.manifest_json.get("execution_mode") == "external_tool"
        assert task.manifest_json.get("tools")
        assert operation is not None and operation.status == "PENDING"
        assert operation.arguments_json == payload
        assert len(outbox) == 1
        assert session.scalar(select(func.count()).select_from(Operation).where(Operation.task_id == task_id)) == 1
    status = httpx.get(f"{API_URL}/v2/tool-calls/{operation_id}", timeout=10)
    assert status.status_code == 200, status.text
    assert status.json()["operation_id"] == operation_id


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_sdk_call_waits_for_durable_order_result(external_tool_services, request):
    services = external_tool_services
    label = uuid4().hex
    payload = _order_payload(label)
    call_key = f"external-sdk-{label}"

    async def call_sdk():
        from production_runtime_sdk import AsyncRuntimeClient

        async with AsyncRuntimeClient(base_url=API_URL) as client:
            return await client.call(
                tool="order.create",
                version="1",
                call_key=call_key,
                arguments=payload,
                timeout=45,
            )

    def run_worker_until_order_is_durable():
        deadline = time.monotonic() + TASK_POLL_TIMEOUT
        while time.monotonic() < deadline:
            run_next("order.create", f"external-sdk-worker-{label}")
            if _order_count(services, payload["customer_id"]) == 1:
                return
            time.sleep(0.05)
        raise AssertionError("SDK call did not cause a durable order operation")

    with ThreadPoolExecutor(max_workers=1) as pool:
        worker_future = pool.submit(run_worker_until_order_is_durable)
        result = asyncio.run(call_sdk())
        worker_future.result(timeout=TASK_POLL_TIMEOUT)

    assert result["customer_id"] == payload["customer_id"]
    assert result["status"] == "CREATED"
    assert _order_count(services, payload["customer_id"]) == 1
    request_key = f"external-tool-call:{hashlib.sha256(call_key.encode()).hexdigest()}"
    with services.runtime_factory() as session:
        task = session.scalar(select(Task).where(Task.request_key == request_key))
        assert task is not None
        operation = session.scalar(select(Operation).where(Operation.task_id == task.task_id))
        assert operation is not None and operation.status == "SUCCEEDED"
        assert task.status == "COMPLETED"
        remote_key = operation.idempotency_key
        task_id = operation.task_id
    rows = _idempotency_rows(services, remote_key)
    assert len(rows) == 1 and rows[0].operation_id == operation.operation_id
    request.addfinalizer(lambda: _delete_task(services, task_id))


@pytest.mark.order_integration
@pytest.mark.integration
@pytest.mark.recovery
def test_sdk_timeout_on_unknown_preserves_call_id_and_can_resume(external_tool_services, request):
    services = external_tool_services
    label = uuid4().hex
    task_id, operation_id, payload, call_key, stable_identity = _start_call(services, label, request)
    work = claim_tool("order.create")
    assert work["operation_id"] == operation_id
    callback(work, "dispatched").raise_for_status()
    expire_lease(services.runtime_factory, operation_id)
    assert _run_recovery(services)["unknown"] == 1
    assert _load_operation(services, operation_id).status == "UNKNOWN"
    assert _order_count(services, payload["customer_id"]) == 0

    async def wait_and_resubmit():
        from production_runtime_sdk import AsyncRuntimeClient, RuntimeWaitTimeout

        async with AsyncRuntimeClient(base_url=API_URL, poll_interval=0.01) as client:
            with pytest.raises(RuntimeWaitTimeout) as timeout_error:
                await client.wait(operation_id, timeout=0.08)
            replay = await client.submit(tool="order.create", version="1", call_key=call_key, arguments=payload)
            return timeout_error.value, replay

    timeout_error, replay = asyncio.run(wait_and_resubmit())
    assert timeout_error.operation_id == operation_id
    assert timeout_error.status == "UNKNOWN"
    assert replay["operation_id"] == operation_id
    assert replay["status"] == "UNKNOWN"
    _assert_stable_identity(services, operation_id, stable_identity)

    result = _drive_worker_until_terminal(services, operation_id, "external-sdk-unknown-resume")
    assert result.status == "SUCCEEDED"
    assert _order_count(services, payload["customer_id"]) == 1
    assert len(_idempotency_rows(services, stable_identity[1])) == 1


@pytest.mark.order_integration
@pytest.mark.integration
def test_second_registered_tool_runs_through_worker_over_business_http(external_tool_services, request):
    services = external_tool_services
    customer_id = f"external-read-customer-{uuid4().hex}"
    arguments = {"customer_id": customer_id}
    call_key = f"external-get-customer-{uuid4()}"
    before = httpx.get(f"{BUSINESS_URL}/test-support/stats", timeout=10)
    before.raise_for_status()
    before_count = before.json().get("by_tool", {}).get("get_customer", 0)

    submitted = _submit_tool_call("get_customer", arguments, call_key)
    assert submitted.status_code == 202, (submitted.status_code, submitted.text)
    operation_id = submitted.json()["operation_id"]
    task_id = submitted.json()["task_id"]
    request.addfinalizer(lambda: _delete_task(services, task_id))

    result = _drive_worker_until_terminal(services, operation_id, "external-get-customer-worker")
    assert result.status == "SUCCEEDED"
    assert result.result_json == {
        "customer_id": customer_id,
        "name": "Test Customer",
        "tier": "standard",
    }

    after = httpx.get(f"{BUSINESS_URL}/test-support/stats", timeout=10)
    after.raise_for_status()
    assert after.json().get("by_tool", {}).get("get_customer", 0) == before_count + 1
    with services.runtime_factory() as session:
        task = session.get(Task, task_id)
        operation = session.get(Operation, operation_id)
        assert task is not None and task.status == "COMPLETED"
        assert operation is not None and operation.tool_name == "get_customer"
        assert operation.status == "SUCCEEDED"


@pytest.mark.order_integration
@pytest.mark.integration
def test_unknown_tool_and_invalid_arguments_create_no_operation(external_tool_services):
    services = external_tool_services
    unknown_key = f"external-unknown-tool-{uuid4()}"
    invalid_key = f"external-invalid-arguments-{uuid4()}"
    unknown = _submit_tool_call("order.delete", {"order_id": "not-allowed"}, unknown_key)
    invalid = _submit_tool_call("get_customer", {"customer_id": "valid", "destination_url": "http://elsewhere"}, invalid_key)
    assert unknown.status_code == 404, (unknown.status_code, unknown.text)
    assert invalid.status_code == 422, (invalid.status_code, invalid.text)

    request_keys = [
        f"external-tool-call:{hashlib.sha256(key.encode()).hexdigest()}"
        for key in (unknown_key, invalid_key)
    ]
    with services.runtime_factory() as session:
        tasks = session.scalars(select(Task).where(Task.request_key.in_(request_keys))).all()
        operations = session.scalars(
            select(Operation).join(Task, Task.task_id == Operation.task_id).where(Task.request_key.in_(request_keys))
        ).all()
        assert tasks == []
        assert operations == []
