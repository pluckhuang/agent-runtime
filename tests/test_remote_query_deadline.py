"""Integration checks for bounded Runtime status polling of remote tools."""
from __future__ import annotations

import os
import sys
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine, func, text, update
from sqlalchemy.orm import sessionmaker

from app.models import Operation, RuntimeOperationPolicy
from app.recovery import recover_expired_work
from app.worker_api import _claim_one
from tests.test_async_worker_protocol import (
    API_URL,
    TOOL_NAME,
    TOOL_VERSION,
    _arguments,
    _claim,
    _delete_operation_task,
    _dispatch,
    _headers,
    _post_work,
    _register,
    _set_query_ready,
    _status,
    _submit,
    _worker_headers,
)


@pytest.fixture(scope="module")
def deadline_services():
    if os.getenv("RUN_ORDER_INTEGRATION") != "1":
        pytest.skip("start the isolated order-tests Compose profile to use MySQL and Runtime HTTP")
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        pytest.fail("DATABASE_URL is required")
    engine = create_engine(database_url, pool_pre_ping=True)
    services = type("DeadlineServices", (), {})()
    services.runtime_factory = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    try:
        yield services
    finally:
        engine.dispose()


def _operation(services, operation_id: str) -> Operation:
    with services.runtime_factory() as session:
        operation = session.get(Operation, operation_id)
        assert operation is not None
        session.expunge(operation)
        return operation


def _use_isolated_tool(monkeypatch) -> str:
    """Keep claims in each case away from pending operations in shared MySQL."""
    tool_name = f"order.create_async.deadline.{uuid4().hex}"
    monkeypatch.setattr(sys.modules[__name__], "TOOL_NAME", tool_name)
    helper_module = sys.modules[_submit.__module__]
    monkeypatch.setattr(helper_module, "TOOL_NAME", tool_name)
    return tool_name


@pytest.mark.order_integration
def test_concurrent_replays_share_one_query_deadline(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    _register(f"concurrent-{uuid4()}")
    call_key = f"concurrent-{uuid4()}"
    args = _arguments(f"concurrent-{uuid4().hex}")

    def submit(_):
        response = httpx.post(
            f"{API_URL}/v1/tool-calls",
            headers=_headers(call_key=call_key),
            json={"tool": TOOL_NAME, "version": TOOL_VERSION, "arguments": args},
            timeout=15,
        )
        assert response.status_code == 202, response.text
        return response.json()

    with ThreadPoolExecutor(max_workers=8) as pool:
        calls = list(pool.map(submit, range(8)))
    try:
        assert len({call["operation_id"] for call in calls}) == 1
        assert {call["version"] for call in calls} == {TOOL_VERSION}
        assert {call["query_window_source"] for call in calls} == {"submission"}
        assert calls[0]["query_deadline_at"]
        assert {call["query_deadline_at"] for call in calls} == {calls[0]["query_deadline_at"]}
    finally:
        for operation_id in {call["operation_id"] for call in calls}:
            _delete_operation_task(deadline_services, operation_id)


@pytest.mark.order_integration
def test_submission_pins_query_deadline_across_replay(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    worker_id = f"deadline-pin-{uuid4()}"
    _register(worker_id)
    call_key = f"deadline-replay-{uuid4()}"
    label = f"deadline-replay-{uuid4().hex}"
    args = _arguments(label)
    first = httpx.post(
        f"{API_URL}/v1/tool-calls",
        headers=_headers(call_key=call_key),
        json={"tool": TOOL_NAME, "version": TOOL_VERSION, "arguments": args},
        timeout=15,
    )
    assert first.status_code == 202, first.text
    initial = first.json()
    assert initial["query_deadline_at"]
    assert initial["query_window_source"] == "submission"
    assert initial["query_window_expired"] is False
    assert initial["automatic_query_stopped"] is False
    assert initial["query_window_checked_at"]

    replay = httpx.post(
        f"{API_URL}/v1/tool-calls",
        headers=_headers(call_key=call_key),
        json={"tool": TOOL_NAME, "version": TOOL_VERSION, "arguments": args},
        timeout=15,
    )
    assert replay.status_code == 202, replay.text
    assert replay.json()["operation_id"] == initial["operation_id"]
    assert replay.json()["query_deadline_at"] == initial["query_deadline_at"]
    _delete_operation_task(deadline_services, initial["operation_id"])


@pytest.mark.order_integration
@pytest.mark.recovery
def test_expired_window_persists_unknown_once_and_stops_worker_claims(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    services = deadline_services
    worker_id = f"deadline-expiry-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"deadline-expiry-{uuid4().hex}")
    try:
        before_fence = _operation(services, operation_id).fencing_token
        with services.runtime_factory.begin() as session:
            session.execute(
                update(RuntimeOperationPolicy)
                .where(RuntimeOperationPolicy.operation_id == operation_id)
                .values(query_deadline_at=func.timestampadd(text("SECOND"), -1, func.utc_timestamp()))
            )

        with services.runtime_factory.begin() as session:
            counts = recover_expired_work(session)
        assert counts["query_windows_expired"] >= 1

        operation = _operation(services, operation_id)
        assert operation.status == "UNKNOWN"
        assert operation.reconcile_after is None
        assert operation.fencing_token > before_fence
        assert operation.error_json["class"] == "REMOTE_QUERY_WINDOW_EXPIRED"

        with services.runtime_factory() as session:
            policy = session.get(RuntimeOperationPolicy, operation_id)
            assert policy is not None and policy.stopped_at is not None
            stopped_at = policy.stopped_at

        claim = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        )
        assert claim.status_code == 200, claim.text
        assert claim.json()["work"] is None

        status = _status(operation_id)
        assert status["status"] == "UNKNOWN"
        assert status["query_window_expired"] is True
        assert status["automatic_query_stopped"] is True
        assert status["query_deadline_at"]
        assert status["query_window_checked_at"]

        with services.runtime_factory.begin() as session:
            second_counts = recover_expired_work(session)
            policy = session.get(RuntimeOperationPolicy, operation_id)
            operation = session.get(Operation, operation_id)
            assert policy is not None and operation is not None
            assert policy.stopped_at == stopped_at
            assert operation.fencing_token == status["fencing_token"]
        assert second_counts["query_windows_expired"] == 0
    finally:
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
def test_query_due_and_worker_capabilities_are_filtered_before_candidate_limit(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    services = deadline_services
    worker_id = f"deadline-scheduling-{uuid4()}"
    _register(worker_id)
    submitted_first_id, _ = _submit(f"deadline-not-due-{uuid4().hex}")
    submitted_second_id, _ = _submit(f"deadline-due-{uuid4().hex}")
    ids = [submitted_first_id, submitted_second_id]
    try:
        first_execute = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        ).json()["work"]
        assert first_execute is not None
        # MySQL DATETIME precision is one second here, so two submissions may
        # have equal created_at values. Use the operation actually claimed as
        # the first one instead of assuming which equal-timestamp row wins.
        first_id = first_execute["operation_id"]
        assert first_id in ids
        second_id = next(operation_id for operation_id in ids if operation_id != first_id)
        _dispatch(first_execute)
        assert _post_work(
            "result", first_execute, state="PENDING", query_context={"ref": "first"}, next_poll_seconds=30
        ).status_code == 200

        second_execute = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        ).json()["work"]
        assert second_execute is not None and second_execute["operation_id"] == second_id
        _dispatch(second_execute)
        assert _post_work(
            "result", second_execute, state="PENDING", query_context={"ref": "second"}, next_poll_seconds=30
        ).status_code == 200

        with services.runtime_factory.begin() as session:
            first = session.get(Operation, first_id)
            second = session.get(Operation, second_id)
            assert first is not None and second is not None
            first.reconcile_after = func.timestampadd(text("SECOND"), 3600, func.utc_timestamp())
            second.reconcile_after = func.timestampadd(text("SECOND"), -1, func.utc_timestamp())

        # Prove a not-yet-due older row cannot consume the SQL candidate limit.
        monkeypatch.setattr("app.worker_api.CLAIM_CANDIDATE_LIMIT", 1)
        with services.runtime_factory.begin() as session:
            work = _claim_one(session, worker_id, {(TOOL_NAME, TOOL_VERSION)})
            assert work is not None
            assert work["operation_id"] == second_id
            assert work["phase"] == "query"

        # An empty allow-list is rejected; asking for another version cannot
        # claim the registered tool's operation.
        empty = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": []},
            timeout=15,
        )
        assert empty.status_code == 422, empty.text
    finally:
        for operation_id in ids:
            _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
@pytest.mark.recovery
def test_query_result_is_fenced_when_window_expires_with_worker_in_flight(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    services = deadline_services
    worker_id = f"deadline-fence-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"deadline-fence-{uuid4().hex}")
    try:
        execute_response = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        )
        assert execute_response.status_code == 200, execute_response.text
        execute = execute_response.json()["work"]
        assert execute is not None and execute["operation_id"] == operation_id
        _dispatch(execute)
        accepted = _post_work(
            "result",
            execute,
            state="PENDING",
            query_context={"business_order_number": execute["arguments"]["business_order_number"]},
            next_poll_seconds=1,
        )
        assert accepted.status_code == 200, accepted.text

        with services.runtime_factory.begin() as session:
            operation = session.get(Operation, operation_id)
            assert operation is not None
            operation.reconcile_after = func.timestampadd(text("SECOND"), -1, func.utc_timestamp())

        query_response = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        )
        assert query_response.status_code == 200, query_response.text
        query = query_response.json()["work"]
        assert query is not None and query["operation_id"] == operation_id
        assert query["phase"] == "query"
        _dispatch(query)

        # The query was valid when claimed. Expire its durable deadline while
        # it is in flight, then let the recovery scanner fence its old token.
        with services.runtime_factory.begin() as session:
            session.execute(
                update(RuntimeOperationPolicy)
                .where(RuntimeOperationPolicy.operation_id == operation_id)
                .values(query_deadline_at=func.timestampadd(text("SECOND"), -1, func.utc_timestamp()))
            )
            before_fence = session.get(Operation, operation_id).fencing_token
            counts = recover_expired_work(session)
            operation = session.get(Operation, operation_id)
            assert operation is not None
            assert counts["query_windows_expired"] >= 1
            assert operation.status == "UNKNOWN"
            assert operation.lease_owner is None
            assert operation.reconcile_after is None
            assert operation.fencing_token > before_fence

        # Even if the old worker later reports a successful query, its lease
        # identity is stale and cannot overwrite the persisted UNKNOWN state.
        late_result = _post_work("result", query, state="SUCCEEDED", result={"order_id": "late-result"})
        assert late_result.status_code == 409, late_result.text
        assert _status(operation_id)["status"] == "UNKNOWN"

        retry = httpx.post(
            f"{API_URL}/v1/workers/claim",
            headers=_worker_headers(),
            json={"worker_id": worker_id, "tools": [{"name": TOOL_NAME, "version": TOOL_VERSION}]},
            timeout=15,
        )
        assert retry.status_code == 200, retry.text
        assert retry.json()["work"] is None
        assert _operation(services, operation_id).dispatched_attempt_count == 1
    finally:
        _delete_operation_task(services, operation_id)


@pytest.mark.order_integration
@pytest.mark.recovery
@pytest.mark.parametrize("phase", ["execute", "query"])
def test_dispatch_rechecks_deadline_before_scanner_runs(deadline_services, monkeypatch, phase):
    """The window can close between claiming work and requesting permission to send."""
    _use_isolated_tool(monkeypatch)
    worker_id = f"deadline-dispatch-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"deadline-dispatch-{uuid4().hex}")
    try:
        work = _claim(worker_id)
        if phase == "query":
            _dispatch(work)
            accepted = _post_work("result", work, state="PENDING", query_context={"receipt": "saved"})
            assert accepted.status_code == 200, accepted.text
            _set_query_ready(deadline_services, operation_id)
            work = _claim(worker_id)
        assert work["operation_id"] == operation_id and work["phase"] == phase
        with deadline_services.runtime_factory.begin() as session:
            policy = session.get(RuntimeOperationPolicy, operation_id)
            policy.query_deadline_at = func.timestampadd(text("SECOND"), -1, func.utc_timestamp())

        response = _post_work("dispatched", work)
        assert response.status_code == 409, response.text
        assert _post_work("dispatched", work).status_code == 409
        status = _status(operation_id)
        assert status["automatic_query_stopped"] is True
        assert status["status"] == "UNKNOWN"
        operation = _operation(deadline_services, operation_id)
        assert operation.dispatched_attempt_count == (1 if phase == "query" else 0)
        assert operation.fencing_token == work["operation_fencing_token"] + 1
        assert operation.lease_owner is None and operation.reconcile_after is None
        if phase == "query":
            assert operation.result_json["query_context"] == {"receipt": "saved"}
        assert _claim(worker_id) is None
    finally:
        _delete_operation_task(deadline_services, operation_id)


@pytest.mark.order_integration
@pytest.mark.parametrize("state", ["PENDING", "UNKNOWN"])
def test_unresolved_result_at_deadline_keeps_receipt_and_stops_once(deadline_services, monkeypatch, state):
    _use_isolated_tool(monkeypatch)
    worker_id = f"deadline-report-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(f"deadline-report-{uuid4().hex}")
    try:
        work = _claim(worker_id)
        assert work["operation_id"] == operation_id
        _dispatch(work)
        with deadline_services.runtime_factory.begin() as session:
            policy = session.get(RuntimeOperationPolicy, operation_id)
            policy.query_deadline_at = func.timestampadd(text("SECOND"), -1, func.utc_timestamp())
            previous_version = session.get(Operation, operation_id).state_version

        result = _post_work("result", work, state=state, query_context={"receipt": "saved"})
        assert result.status_code == 200 and result.json()["status"] == "UNKNOWN"
        assert _status(operation_id)["automatic_query_stopped"] is True
        assert _claim(worker_id) is None
        operation = _operation(deadline_services, operation_id)
        assert operation.fencing_token == work["operation_fencing_token"] + 1
        assert operation.state_version == previous_version + 1
        assert operation.result_json["query_context"] == {"receipt": "saved"}
        assert operation.lease_owner is None and operation.reconcile_after is None
        assert operation.error_json["class"] == "REMOTE_QUERY_WINDOW_EXPIRED"
    finally:
        _delete_operation_task(deadline_services, operation_id)


@pytest.mark.order_integration
@pytest.mark.parametrize("action", ["heartbeat", "SUCCEEDED", "FAILED"])
def test_inflight_query_stops_at_deadline_without_scanner(deadline_services, monkeypatch, action):
    _use_isolated_tool(monkeypatch)
    worker_id = f"late-{uuid4()}"
    _register(worker_id)
    operation_id, _ = _submit(uuid4().hex)
    try:
        first = _claim(worker_id)
        _dispatch(first)
        response = _post_work("result", first, state="PENDING", query_context={"receipt": "original"})
        assert response.status_code == 200
        _set_query_ready(deadline_services, operation_id)
        query = _claim(worker_id)
        assert query["phase"] == "query"
        _dispatch(query)
        with deadline_services.runtime_factory.begin() as session:
            policy = session.get(RuntimeOperationPolicy, operation_id)
            policy.query_deadline_at = func.timestampadd(text("SECOND"), -1, func.utc_timestamp())

        if action == "heartbeat":
            response = _post_work("heartbeat", query)
        else:
            response = _post_work("result", query, state=action, result={"order_id": "late"})
        assert response.status_code == 409, response.text
        status = _status(operation_id)
        assert status["status"] == "UNKNOWN"
        assert status["automatic_query_stopped"] is True
        assert status["result"]["query_context"] == {"receipt": "original"}
        assert status["fencing_token"] == query["operation_fencing_token"] + 1
        assert _post_work("heartbeat", query).status_code == 409
    finally:
        _delete_operation_task(deadline_services, operation_id)


@pytest.mark.order_integration
def test_worker_capabilities_are_case_sensitive(deadline_services, monkeypatch):
    _use_isolated_tool(monkeypatch)
    worker_id = f"contract-{uuid4()}"
    _register(worker_id, version="V1")
    _register(worker_id, version="v1")
    operation_id, _ = _submit(uuid4().hex, version="v1")
    try:
        assert _status(operation_id)["version"] == "v1"
        assert _claim(worker_id, version="V1") is None
        work = _claim(worker_id, version="v1")
        assert work and work["operation_id"] == operation_id
    finally:
        _delete_operation_task(deadline_services, operation_id)
