from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy.orm import sessionmaker

from app.models import Attempt, Operation, Task
from app.recovery import recover_expired_work
from app.scheduling import Waiters
from tests.default_tools import (
    callback,
    claim_tool,
    execute_claim,
    expire_lease,
    run_next,
)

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
    engine, _ = integration_services
    factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    key = f"worker-crash-{uuid4()}"
    response = httpx.post(
        f"{API_URL}/v2/tool-calls",
        headers={"Idempotency-Key": key},
        json={"tool": "get_customer", "version": "1", "arguments": {"customer_id": "customer-test-1"}},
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
            "get_customer",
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
    expire_lease(factory, operation_id)
    with factory.begin() as session:
        counts = recover_expired_work(session)
        operation = session.get(Operation, operation_id)
        abandoned = session.get(Attempt, attempt_id)
        assert counts["claimed"] == 1
        assert operation.status == "PENDING"
        assert abandoned.status == "ABANDONED"

    claim = claim_tool("get_customer")
    assert claim["operation_fencing_token"] >= 2
    stale = dict(
        claim,
        worker_id=abandoned.worker_id,
        attempt_id=attempt_id,
        operation_fencing_token=abandoned.operation_fencing_token,
    )
    assert callback(stale, "dispatched").status_code == 409
    execute_claim(claim)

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
    expire_lease(factory, operation_id)
    with factory.begin() as session:
        counts = recover_expired_work(session)
        operation = session.get(Operation, operation_id)
        attempt = session.get(Attempt, attempt_id)
        assert counts["unknown"] == 1
        assert operation.status == "UNKNOWN"
        assert attempt.status == "UNKNOWN"

    assert run_next("get_customer")
    assert not run_next("get_customer")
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
    assert run_next("get_customer")
    with factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation.status == "UNKNOWN"

    # The SDK sees UNKNOWN and performs GET reconciliation. It must not POST again.
    assert run_next("get_customer") is True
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
    assert run_next("get_customer")

    assert run_next("get_customer") is True
    with factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation.status == "UNKNOWN"
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["reconcile_count"] == 1

    assert run_next("get_customer") is False
    stats = _business_stats()
    assert stats["dispatch_count"] == 1
    assert stats["reconcile_count"] == 1


@pytest.mark.integration
def test_stale_wakeup_does_not_block_ready_work(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("success")

    waiters = Waiters()
    waiting = waiters.subscribe({("get_customer", "1")})
    waiters.notify(("get_customer", "stale-version"))
    assert not waiting.is_set()
    assert run_next("get_customer") is True
    with factory() as session:
        assert session.get(Operation, operation_id).status == "SUCCEEDED"
    assert _business_stats()["dispatch_count"] == 1


@pytest.mark.integration
def test_reconciliation_runs_while_new_work_is_pending(operation_case):
    factory, _, operation_id = operation_case
    _configure_business("drop_after_record")
    assert run_next("get_customer")
    with factory() as session:
        assert session.get(Operation, operation_id).status == "UNKNOWN"

    response = httpx.post(
        f"{API_URL}/v2/tool-calls",
        headers={"Idempotency-Key": f"busy-{uuid4()}"},
        json={"tool": "get_customer", "version": "1", "arguments": {"customer_id": "another-customer"}},
        timeout=10,
    )
    response.raise_for_status()
    other = response.json()
    try:
        assert run_next("get_customer")
        with factory() as session:
            assert session.get(Operation, operation_id).status == "SUCCEEDED"
            assert session.get(Operation, other["operation_id"]).status == "PENDING"
        assert run_next("get_customer")
        assert _business_stats()["dispatch_count"] == 2
    finally:
        with factory.begin() as session:
            session.delete(session.get(Task, other["task_id"]))
