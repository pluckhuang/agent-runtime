"""Exercise the public Worker protocol against the isolated Runtime and MySQL."""

import asyncio
import os
from datetime import timedelta
from uuid import uuid4

import httpx
import pytest
from production_runtime_sdk import AsyncRuntimeClient, ToolCallUnresolved, ToolContext, ToolResult, ToolWorker
from sqlalchemy import delete, select

from app.db import SessionLocal
from app.models import Attempt, Operation, OutboxEvent, RuntimeOperationPolicy, RuntimeToolContract, utcnow
from app.recovery import recover_expired_work

URL = "http://test-api:8000"
TOKEN = os.getenv("RUNTIME_WORKER_TOKEN")
pytestmark = pytest.mark.integration


def identity(work):
    return {
        key: work[key]
        for key in (
            "worker_id",
            "operation_id",
            "attempt_id",
            "operation_fencing_token",
            "task_fencing_token",
        )
    }


def proof(work):
    return {
        "operation_id": work["operation_id"],
        "idempotency_key": work["idempotency_key"],
        "evidence_ref": "audit/" + work["attempt_id"],
        "durable_idempotency": True,
    }


class Calls:
    def __init__(self, http, budget):
        self.http = http
        self.name = "asset.copy." + uuid4().hex
        self.tool = {"name": self.name, "version": "1"}
        self.budget = budget
        self.keys = []
        self.worker = ToolWorker(URL, "asset-worker", api_key=TOKEN)

        @self.worker.tool(self.name, max_safe_retries=budget)
        async def copy(asset: str, context: ToolContext):
            self.keys.append(context.idempotency_key)
            return ToolResult.unknown({"reason": "NO_RESPONSE"})

        @copy.query
        async def lookup(asset: str, context: ToolContext):
            # The fixture simulates an authoritative absence receipt.
            return ToolResult.confirmed_absent(
                operation_id=context.operation_id,
                idempotency_key=context.idempotency_key,
                evidence_ref="audit/" + context.attempt_id,
                durable_idempotency=True,
            )

    async def submit(self, asset="photo"):
        return await self.http.post(
            "/v2/tool-calls",
            headers={"Idempotency-Key": self.name},
            json={"tool": self.name, "version": "1", "arguments": {"asset": asset}},
        )

    async def claim(self, phase, dispatch=False):
        response = await self.http.post(
            "/v2/workers/claim",
            json={
                "worker_id": self.worker.worker_id,
                "tools": [self.tool],
                "wait_seconds": 1,
            },
        )
        response.raise_for_status()
        work = response.json()["work"]
        assert work and work["phase"] == phase and work["operation_id"] == self.operation_id
        if dispatch:
            response = await self.http.post("/v2/workers/dispatched", json=identity(work))
            response.raise_for_status()
        return work

    def due(self):
        with SessionLocal.begin() as db:
            record = db.get(Operation, self.operation_id)
            assert record.status == "UNKNOWN"
            record.reconcile_after = utcnow() - timedelta(seconds=2)

    async def status(self):
        response = await self.http.get("/v2/tool-calls/" + self.operation_id)
        response.raise_for_status()
        return response.json()

    async def absent(self, work, **changes):
        return await self.http.post(
            "/v2/workers/result",
            json={
                **identity(work),
                "state": "CONFIRMED_ABSENT",
                "retry_evidence": {**proof(work), **changes},
            },
        )


@pytest.fixture
async def calls(integration_services, request):
    async with httpx.AsyncClient(base_url=URL, headers={"Authorization": f"Bearer {TOKEN}"}) as http:
        tool = Calls(http, getattr(request, "param", 1))
        try:
            await tool.worker.register()
            response = await tool.submit()
            response.raise_for_status()
            tool.operation_id = response.json()["operation_id"]
            yield tool
        finally:
            await tool.worker.aclose()
            with SessionLocal.begin() as db:
                if hasattr(tool, "operation_id"):
                    db.delete(db.get(Operation, tool.operation_id).task)
                db.execute(delete(RuntimeToolContract).where(RuntimeToolContract.tool_name == tool.name))


async def test_retry_reuses_keys_and_stops_at_budget(calls):
    for _ in range(2):
        await calls.worker._run_claim(await calls.claim("execute"))
        calls.due()
        await calls.worker._run_claim(await calls.claim("query"))
    assert len(calls.keys) == 2 and len(set(calls.keys)) == 1
    state = await calls.status()
    assert state["status"] == "UNKNOWN" and state["automatic_query_stopped"]
    assert state["error"]["class"] == "SAFE_RETRY_BUDGET_EXHAUSTED"
    assert state["max_safe_retries"] == state["safe_retry_count"] == 1
    assert state["dispatched_attempt_count"] == state["reconcile_attempt_count"] == 2
    async with AsyncRuntimeClient(URL) as client:
        with pytest.raises(ToolCallUnresolved):
            await client.wait(calls.operation_id, timeout=2)
    with SessionLocal() as db:
        events = db.scalars(
            select(OutboxEvent.generation).where(OutboxEvent.operation_id == calls.operation_id)
        )
        assert sorted(events) == [1, 2]


async def test_only_one_concurrent_receipt_creates_a_new_generation(calls):
    await calls.worker._run_claim(await calls.claim("execute"))
    calls.due()
    work = await calls.claim("query", dispatch=True)
    replies = await asyncio.gather(calls.absent(work), calls.absent(work))
    assert sorted(r.status_code for r in replies) == [200, 409]
    with SessionLocal() as db:
        attempt = db.get(Attempt, work["attempt_id"])
        assert attempt.response_json["retry_evidence"] == proof(work)
    next_work = await calls.claim("execute", dispatch=True)
    assert next_work["idempotency_key"] == work["idempotency_key"]
    assert next_work["attempt_id"] != work["attempt_id"]
    assert next_work["operation_fencing_token"] > work["operation_fencing_token"]
    response = await calls.http.post(
        "/v2/workers/result",
        json={
            **identity(next_work),
            "state": "SUCCEEDED",
            "result": {"stored": True},
        },
    )
    assert response.json()["status"] == "SUCCEEDED"
    assert (await calls.submit()).json()["operation_id"] == calls.operation_id
    assert (await calls.status())["safe_retry_count"] == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"durable_idempotency": False},
        {"durable_idempotency": 1},
        {"idempotency_key": "different"},
        {"operation_id": str(uuid4())},
        {"evidence_ref": "  "},
    ],
)
async def test_weak_or_unrelated_evidence_is_rejected(calls, changes):
    await calls.worker._run_claim(await calls.claim("execute"))
    calls.due()
    work = await calls.claim("query", dispatch=True)
    assert (await calls.absent(work, **changes)).status_code == 422
    assert (await calls.status())["safe_retry_count"] == 0
    response = await calls.http.post(
        "/v2/workers/result",
        json={
            **identity(work),
            "state": "UNKNOWN",
            "error": {"status": 404},
        },
    )
    assert response.json()["status"] == "UNKNOWN"


@pytest.mark.parametrize("calls", [0], indirect=True)
async def test_retries_disabled_by_default(calls):
    await calls.worker._run_claim(await calls.claim("execute"))
    calls.due()
    work = await calls.claim("query", dispatch=True)
    assert (await calls.absent(work)).status_code == 422
    assert (await calls.status())["max_safe_retries"] == 0


async def test_execution_cannot_request_its_own_retry(calls):
    work = await calls.claim("execute", dispatch=True)
    assert (await calls.absent(work)).status_code == 422
    assert (await calls.status())["safe_retry_count"] == 0


@pytest.mark.parametrize("expiry", ["lease", "deadline"])
async def test_late_absence_cannot_restart_execution(calls, expiry):
    await calls.worker._run_claim(await calls.claim("execute"))
    calls.due()
    work = await calls.claim("query", dispatch=True)
    with SessionLocal.begin() as db:
        past = utcnow() - timedelta(seconds=3)
        if expiry == "lease":
            db.get(Operation, calls.operation_id).lease_until = past
        else:
            db.get(RuntimeOperationPolicy, calls.operation_id).query_deadline_at = past
    assert (await calls.absent(work)).status_code == 409
    state = await calls.status()
    assert state["safe_retry_count"] == 0
    assert state["automatic_query_stopped"] == (expiry == "deadline")


async def test_unacknowledged_claim_recovered_without_consuming_budget(calls):
    first = await calls.claim("execute")
    with SessionLocal.begin() as db:
        db.get(Operation, calls.operation_id).lease_until = utcnow() - timedelta(seconds=3)
    with SessionLocal.begin() as db:
        recover_expired_work(db)
    second = await calls.claim("execute")
    assert first["idempotency_key"] == second["idempotency_key"]
    assert (await calls.http.post("/v2/workers/dispatched", json=identity(first))).status_code == 409
    await calls.worker._run_claim(second)
    assert (await calls.status())["dispatched_attempt_count"] == 1


async def test_concurrent_replay_and_immutable_budget(calls):
    responses = await asyncio.gather(*(calls.submit() for _ in range(8)))
    assert {r.json()["operation_id"] for r in responses} == {calls.operation_id}
    assert (await calls.submit("different")).status_code == 409
    await calls.worker.register()
    item = calls.worker._tools[(calls.name, "1")].registration
    for budget, status in [(0, 409), (2, 409), (5, 422), (-1, 422), (True, 422)]:
        response = await calls.http.post(
            "/v2/workers/register",
            json={
                "worker_id": "other",
                "tools": [{**item, "max_safe_retries": budget}],
            },
        )
        assert response.status_code == status
    assert (await calls.status())["max_safe_retries"] == 1


async def test_completed_receipt_can_be_read_without_a_live_tool(calls):
    work = await calls.claim("execute", dispatch=True)
    response = await calls.http.post(
        "/v2/workers/result",
        json={
            **identity(work),
            "state": "SUCCEEDED",
            "result": {"receipt": "archived"},
        },
    )
    response.raise_for_status()
    with SessionLocal.begin() as db:
        db.execute(delete(RuntimeToolContract).where(RuntimeToolContract.tool_name == calls.name))
    assert (await calls.status())["result"] == {"receipt": "archived"}
    assert (await calls.submit()).status_code == 404


async def test_lost_dispatch_ack_releases_only_a_query(calls):
    first = await calls.claim("execute", dispatch=True)
    with SessionLocal.begin() as db:
        db.get(Operation, calls.operation_id).lease_until = utcnow() - timedelta(seconds=3)
    with SessionLocal.begin() as db:
        recover_expired_work(db)
    query = await calls.claim("query", dispatch=True)
    assert query["idempotency_key"] == first["idempotency_key"]
    response = await calls.http.post(
        "/v2/workers/result",
        json={
            **identity(query),
            "state": "SUCCEEDED",
            "result": {"receipt": "found"},
        },
    )
    response.raise_for_status()
    assert (await calls.status())["dispatched_attempt_count"] == 1


async def test_unknown_tool_and_invalid_input_do_not_dispatch(calls):
    for name, arguments, status in [
        (uuid4().hex, {"asset": "v"}, 404),
        (calls.name, {"wrong": "input"}, 422),
    ]:
        response = await calls.http.post(
            "/v2/tool-calls",
            headers={"Idempotency-Key": uuid4().hex},
            json={"tool": name, "version": "1", "arguments": arguments},
        )
        assert response.status_code == status
    assert (await calls.status())["attempt_count"] == 0


async def test_authoritative_query_requires_a_handler(calls):
    worker = ToolWorker(URL, "invalid-registration", api_key=TOKEN)
    try:

        @worker.tool("asset.export", max_safe_retries=1)
        async def export(asset: str):
            return ToolResult.unknown()

        with pytest.raises(ValueError, match="query handler"):
            await worker.register()
    finally:
        await worker.aclose()


async def test_wrong_worker_cannot_heartbeat_or_complete(calls):
    work = await calls.claim("execute", dispatch=True)
    wrong = {**identity(work), "worker_id": "another-worker"}
    assert (await calls.http.post("/v2/workers/heartbeat", json=wrong)).status_code == 409
    response = await calls.http.post("/v2/workers/result", json={**wrong, "state": "SUCCEEDED"})
    assert response.status_code == 409
    assert (await calls.status())["status"] == "DISPATCHED"
