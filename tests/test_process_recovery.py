from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.models import Attempt, Operation, Task
from app.outbox import REDIS_QUEUE
from app.worker import Worker
from app.recovery import recover_expired_work


BUSINESS_TEST_URL = "http://mock-business:8003"
API_URL = "http://test-api:8000"


def _configure_business(mode: str, *, delay_seconds: float = 0.0) -> dict:
    response = httpx.post(
        f"{BUSINESS_TEST_URL}/test-support/config",
        json={"mode": mode, "reset": True, "delay_seconds": delay_seconds},
        timeout=5,
    )
    response.raise_for_status()
    return response.json()


def _business_stats() -> dict:
    response = httpx.get(f"{BUSINESS_TEST_URL}/test-support/stats", timeout=5)
    response.raise_for_status()
    return response.json()


def _wait_for_file(path: Path, process: subprocess.Popen, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if process.poll() is not None:
            raise AssertionError(f"child process exited early with status {process.returncode}")
        time.sleep(0.1)
    raise AssertionError("timed out waiting for child process marker")


def _kill(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(timeout=5)


@pytest.fixture
def operation_case(integration_services):
    engine, redis_client = integration_services
    redis_client.delete("production-agent-runtime:operation-wakeups")
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    key = f"worker-crash-{uuid4()}"
    response = httpx.post(
        f"{API_URL}/v1/tool-calls",
        headers={"Idempotency-Key": key},
        json={"tool": "get_customer", "arguments": {"customer_id": "customer-test-1"}},
        timeout=10,
    )
    response.raise_for_status()
    task_id = response.json()["task_id"]
    operation_id = response.json()["operation_id"]

    yield factory, task_id, operation_id
    _configure_business("success")

    with factory.begin() as session:
        task = session.get(Task, task_id)
        if task is not None:
            session.delete(task)


def _launch_worker_crasher(phase: str, operation_id: str, marker: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "tests.crash_worker",
            phase,
            operation_id,
            str(marker),
            "2",
        ],
        env=os.environ.copy(),
    )


@pytest.mark.integration
@pytest.mark.recovery
def test_killed_worker_before_dispatch_is_reclaimed_and_sent_once(operation_case, tmp_path):
    factory, _, operation_id = operation_case
    _configure_business("success")
    marker = tmp_path / "claimed.marker"
    process = _launch_worker_crasher("claimed", operation_id, marker)
    try:
        _wait_for_file(marker, process)
        attempt_id = marker.read_text(encoding="utf-8")
    finally:
        _kill(process)

    assert _business_stats()["dispatch_count"] == 0
    time.sleep(2.2)
    with factory.begin() as session:
        counts = recover_expired_work(session)
        operation = session.get(Operation, operation_id)
        abandoned = session.get(Attempt, attempt_id)
        assert counts["claimed"] == 1
        assert operation.status == "PENDING"
        assert abandoned.status == "ABANDONED"

    worker = Worker(
        worker_id="worker-after-claimed-crash",
        business_base_url=BUSINESS_TEST_URL,
        redis_url=os.getenv("REDIS_URL"),
        session_factory=factory,
    )
    claim = worker.claim_operation(operation_id)
    assert claim is not None
    assert claim.operation_fencing_token >= 2
    with Session(factory.kw["bind"]) as session:
        old_attempt = session.scalar(select(Attempt).where(Attempt.operation_id == operation_id).order_by(Attempt.attempt_no))
        assert old_attempt is not None
        stale_claim = replace(
            claim,
            worker_id=old_attempt.worker_id,
            attempt_id=old_attempt.attempt_id,
            operation_fencing_token=old_attempt.operation_fencing_token,
        )
    assert worker._mark_dispatched(stale_claim) is False
    assert worker._execute(claim) == "SUCCEEDED"

    with factory() as session:
        operation = session.get(Operation, operation_id)
        operation_status = operation.status
    assert operation_status == "SUCCEEDED"
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["by_tool"] == {"get_customer": 1}


@pytest.mark.integration
@pytest.mark.recovery
def test_killed_worker_after_dispatched_barrier_stays_unknown_without_post(operation_case, tmp_path):
    factory, _, operation_id = operation_case
    _configure_business("success")
    marker = tmp_path / "dispatched.marker"
    process = _launch_worker_crasher("dispatched", operation_id, marker)
    try:
        _wait_for_file(marker, process)
        attempt_id = marker.read_text(encoding="utf-8")
    finally:
        _kill(process)

    assert _business_stats()["dispatch_count"] == 0
    time.sleep(2.2)
    with factory.begin() as session:
        counts = recover_expired_work(session)
        operation = session.get(Operation, operation_id)
        attempt = session.get(Attempt, attempt_id)
        assert counts["unknown"] == 1
        assert operation.status == "UNKNOWN"
        assert attempt.status == "UNKNOWN"

    worker = Worker(
        worker_id="reconciler-after-dispatched-crash",
        business_base_url=BUSINESS_TEST_URL,
        redis_url=os.getenv("REDIS_URL"),
        session_factory=factory,
    )
    assert worker.reconcile_operation(operation_id) == "UNKNOWN"
    assert worker.process_once() is False
    with factory() as session:
        operation = session.get(Operation, operation_id)
        operation_status = operation.status
    assert operation_status == "UNKNOWN"
    stats = _business_stats()
    assert stats["dispatch_count"] == 0
    assert stats["reconcile_count"] == 1


@pytest.mark.integration
@pytest.mark.recovery
def test_external_response_loss_is_reconciled_without_duplicate_post(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("drop_after_record")
    worker = Worker(
        worker_id="worker-response-lost",
        business_base_url=BUSINESS_TEST_URL,
        redis_url=os.getenv("REDIS_URL"),
        session_factory=factory,
    )

    claim = worker.claim_operation(operation_id)
    assert claim is not None
    assert worker._execute(claim) == "UNKNOWN"
    with factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation.status == "UNKNOWN"

    # process_once sees UNKNOWN and performs GET reconciliation. It must not POST again.
    assert worker.process_once() is True
    with factory() as session:
        operation = session.get(Operation, operation_id)
        operation_status = operation.status
    assert operation_status == "SUCCEEDED"
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["reconcile_count"] == 1


@pytest.mark.integration
@pytest.mark.recovery
def test_unknown_without_remote_record_remains_unknown_and_is_not_reposted(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("drop_without_record")
    worker = Worker(
        worker_id="worker-unknown-no-record",
        business_base_url=BUSINESS_TEST_URL,
        redis_url=os.getenv("REDIS_URL"),
        session_factory=factory,
    )
    claim = worker.claim_operation(operation_id)
    assert claim is not None
    assert worker._execute(claim) == "UNKNOWN"

    assert worker.process_once() is True
    with factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation.status == "UNKNOWN"
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["reconcile_count"] == 1

    assert worker.process_once() is False
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["reconcile_count"] == 1


@pytest.mark.integration
def test_stale_wakeup_does_not_block_ready_work(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("success")
    worker = Worker(session_factory=factory, business_base_url=BUSINESS_TEST_URL)

    worker.redis.lpush(REDIS_QUEUE, json.dumps({"operation_id": str(uuid4()), "generation": 1}))
    assert worker.process_once() is True
    with factory() as session:
        assert session.get(Operation, operation_id).status == "SUCCEEDED"
    assert _business_stats()["dispatch_count"] == 1


@pytest.mark.integration
def test_reconciliation_runs_while_new_work_is_pending(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("drop_after_record")
    worker = Worker(session_factory=factory, business_base_url=BUSINESS_TEST_URL)
    assert worker.process_once()
    with factory() as session:
        assert session.get(Operation, operation_id).status == "UNKNOWN"

    response = httpx.post(
        f"{API_URL}/v1/tool-calls",
        headers={"Idempotency-Key": f"busy-{uuid4()}"},
        json={"tool": "get_customer", "arguments": {"customer_id": "another-customer"}},
        timeout=10,
    )
    response.raise_for_status()
    other = response.json()
    try:
        assert worker.process_once()
        with factory() as session:
            assert session.get(Operation, operation_id).status == "SUCCEEDED"
            assert session.get(Operation, other["operation_id"]).status == "PENDING"
        assert worker.process_once()
        assert _business_stats()["dispatch_count"] == 2
    finally:
        with factory.begin() as session:
            session.delete(session.get(Task, other["task_id"]))
