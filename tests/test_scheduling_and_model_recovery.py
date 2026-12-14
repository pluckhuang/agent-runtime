"""Regression cases specific to SDK scheduling, gateway evidence and model billing."""

import asyncio
import os
from uuid import uuid4

import httpx
import pytest
from production_runtime_sdk import ToolContext, ToolWorker
from sqlalchemy import delete

from app.api import app
from app.db import SessionLocal
from app.models import Task
from app.scheduling import Waiters
from app.tool_registry import TOOL_REGISTRY
from examples.builtin_worker import attach
from examples.llm_worker import MODEL, PROMPT_VERSION, Generator, Ledger, ScriptInput


def context():
    return ToolContext(str(uuid4()), str(uuid4()), str(uuid4()), "default", "demo", 1, 1, "stable")


def script(**options):
    return ScriptInput(
        text="示例",
        model=MODEL,
        prompt_version=PROMPT_VERSION,
        max_output_tokens=64,
        budget_micros=500,
        **options,
    )


async def test_saved_completion_survives_worker_restart_without_second_post(tmp_path):
    requests = []

    def model(request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "model": MODEL,
                "choices": [{"message": {"content": "摘要"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 3},
            },
        )

    path = tmp_path / "usage.sqlite"
    call = context()
    async with httpx.AsyncClient(base_url="http://mock/", transport=httpx.MockTransport(model)) as client:
        first = await Generator(Ledger(path), client).generate(script(), call)
        assert first.result["cost_micros"] == 16
        restarted = Generator(Ledger(path), client)
        assert await restarted.query(script(), call, None) == first
        assert await restarted.generate(script(), call) == first
    assert len(requests) == 1


async def test_timeout_and_missing_receipt_never_reissue_paid_request(tmp_path):
    requests = []

    def drop(request):
        requests.append(request)
        raise httpx.ReadTimeout("lost response")

    call = context()
    async with httpx.AsyncClient(base_url="http://mock/", transport=httpx.MockTransport(drop)) as client:
        service = Generator(Ledger(tmp_path / "usage.sqlite"), client)
        for _ in range(2):
            assert (await service.generate(script(max_retries=2), call)).state == "UNKNOWN"
        assert (await service.query(script(), call, None)).state == "UNKNOWN"
    assert len(requests) == 1


@pytest.mark.parametrize(
    "body,expected",
    [
        ({"accepted": False, "charged": False}, 2),
        ({"accepted": 0, "charged": 0}, 1),
        ({"accepted": False, "charged": False, "pending": True}, 1),
        ({}, 1),
    ],
)
async def test_cost_and_retry_bounds(tmp_path, body, expected):
    requests = []

    def reject(request):
        requests.append(request)
        return httpx.Response(429, json=body)

    async with httpx.AsyncClient(base_url="http://mock/", transport=httpx.MockTransport(reject)) as client:
        service = Generator(Ledger(tmp_path / "usage.sqlite"), client)
        result = await service.generate(script().model_copy(update={"budget_micros": 1}), context())
        assert result.error["code"] == "BUDGET_EXCEEDED"
        assert not requests
        result = await service.generate(script(max_retries=1), context())
        assert result.state == ("FAILED" if expected == 2 else "UNKNOWN")
        assert len(requests) == expected


async def test_one_notification_only_wakes_one_matching_version():
    waiters = Waiters()
    old = waiters.subscribe({("a", "1")})
    first = waiters.subscribe({("a", "2")})
    second = waiters.subscribe({("a", "2")})
    waiters.notify(("a", "2"))
    assert first.is_set() and not second.is_set() and not old.is_set()


async def test_long_poll_timeout_and_worker_scope(monkeypatch):
    monkeypatch.setenv("RUNTIME_WORKER_TOKEN", "test")
    monkeypatch.setenv("RUNTIME_BUILTIN_TOKEN", "different")
    from app import worker_api

    calls = []

    def claim(*args):
        calls.append(args)
        return None if len(calls) == 1 else {"operation_id": "assigned", "phase": "execute"}

    monkeypatch.setattr(worker_api, "_try_claim", claim)
    waiters = app.state.waiters = Waiters()
    async with httpx.AsyncClient(
        base_url="http://runtime",
        transport=httpx.ASGITransport(app=app),
        headers={"Authorization": "Bearer test"},
    ) as client:
        payload = {"worker_id": "test", "tools": [{"name": "example", "version": "1"}], "wait_seconds": 3}
        future = asyncio.create_task(client.post("/v2/workers/claim", json=payload))
        async with asyncio.timeout(1):
            while not calls:
                await asyncio.sleep(0.01)
        assert not future.done()
        waiters.notify(("example", "1"))
        response = await asyncio.wait_for(future, 1)
        assert response.json()["work"]["operation_id"] == "assigned"
        assert not waiters.pending
        metrics = (await client.get("/metrics")).text
        assert "runtime_execute_claims_total 1" in metrics
        assert "runtime_waiting_workers 0" in metrics
        payload["tools"][0]["name"] = "order.create"
        assert (await client.post("/v2/workers/claim", json=payload)).status_code == 403
        payload["worker_id"] = "builtin:test"
        assert (await client.post("/v2/workers/claim", json=payload)).status_code == 401


@pytest.mark.order_integration
async def test_sdk_gateway_durable_absence_then_recover_committed_order(integration_services):
    # No other Worker is running in this isolated profile. Simulate the two
    # different send-barrier crashes using real gateway evidence.
    label = uuid4().hex
    worker = ToolWorker(
        "http://test-api:8000", "builtin:" + label, api_key=os.environ["RUNTIME_BUILTIN_TOKEN"]
    )
    attach(worker, TOOL_REGISTRY["order.create"])
    await worker.register()
    tool = worker._tools[("order.create", "1")]
    async with httpx.AsyncClient(base_url="http://test-api:8000") as client:
        response = await client.post(
            "/v2/tool-calls",
            headers={"Idempotency-Key": label},
            json={
                "tool": "order.create",
                "version": "1",
                "arguments": {
                    "customer_id": label,
                    "currency": "USD",
                    "items": [{"sku": "test", "quantity": 1, "unit_price_minor": 123}],
                },
            },
        )
        response.raise_for_status()
        operation = response.json()
        try:

            async def claim(phase):
                body = await worker._post(
                    "/v2/workers/claim",
                    {
                        "worker_id": worker.worker_id,
                        "tools": [{"name": "order.create", "version": "1"}],
                    },
                )
                work = body["work"]
                assert work["operation_id"] == operation["operation_id"] and work["phase"] == phase
                return work

            execute = tool.execute_handler

            async def dropped_before_send(arguments, context):
                raise RuntimeError("no remote record")

            async def dropped_after_send(arguments, context):
                receipt = await execute(arguments, context)
                assert receipt.result["status_code"] in (200, 201)
                raise RuntimeError("lost after creation")

            tool.execute_handler = dropped_before_send
            await worker._run_claim(await claim("execute"))
            await worker._run_claim(await claim("query"))
            tool.execute_handler = dropped_after_send
            await worker._run_claim(await claim("execute"))
            await worker._run_claim(await claim("query"))
            state = (await client.get("/v2/tool-calls/" + operation["operation_id"])).json()
            assert state["status"] == "SUCCEEDED"
            assert state["dispatched_attempt_count"] == 2
            assert state["reconcile_attempt_count"] == 2
        finally:
            await worker.aclose()
            with SessionLocal.begin() as session:
                session.execute(delete(Task).where(Task.task_id == operation["task_id"]))


@pytest.mark.parametrize("backlog", [True, False])
async def test_simultaneous_probes_share_only_empty_responses(monkeypatch, backlog):
    from app import worker_api

    calls = []
    started = asyncio.Event()
    release = asyncio.Event()
    waiters = Waiters()

    async def run_claim(func, worker_id, requested, builtin):
        calls.append(worker_id)
        started.set()
        await release.wait()
        return {"owner": worker_id} if backlog else None

    monkeypatch.setattr(worker_api.asyncio, "to_thread", run_claim)
    first = asyncio.create_task(worker_api._probe("A", {("tool", "1")}, False, waiters))
    await started.wait()
    other = asyncio.create_task(worker_api._probe("B", {("tool", "1")}, False, waiters))
    await asyncio.sleep(0)
    release.set()
    results = await asyncio.gather(first, other)
    assert not waiters.probes
    if backlog:
        assert results == [{"owner": "A"}, {"owner": "B"}]
    else:
        assert results == [None, None]
        assert calls == ["A"]


@pytest.mark.order_integration
@pytest.mark.parametrize("lost_before_save", [True, False])
async def test_model_restart_queries_only(integration_services, tmp_path, lost_before_save):
    """Drop the Worker result before Runtime can ACK it. Restart with the same ledger."""
    from datetime import timedelta

    from app.models import Operation, utcnow
    from app.recovery import recover_expired_work

    requests = []
    tool_name = "summary." + uuid4().hex
    path = tmp_path / "calls.sqlite"
    api = "http://test-api:8000"

    def provider(request):
        requests.append(request)
        if lost_before_save:
            raise httpx.ReadTimeout("model accepted but no receipt")
        return httpx.Response(
            200,
            json={
                "model": MODEL,
                "choices": [{"message": {"content": "summary"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 3},
            },
        )

    async def run_attempt(phase):
        async with httpx.AsyncClient(
            base_url="http://model/", transport=httpx.MockTransport(provider)
        ) as model:
            generator = Generator(Ledger(path), model)
            worker = ToolWorker(api, f"llm-{phase}", api_key=os.environ["RUNTIME_WORKER_TOKEN"])
            handler = worker.tool(tool_name)(generator.generate)
            handler.query(generator.query)
            async with worker:
                if phase == "execute":
                    response = await client.post(
                        "/v2/tool-calls",
                        headers={"Idempotency-Key": tool_name},
                        json={"tool": tool_name, "version": "1", "arguments": script().model_dump()},
                    )
                    response.raise_for_status()
                    operation.update(response.json())
                work = (
                    await worker._post(
                        "/v2/workers/claim",
                        {
                            "worker_id": worker.worker_id,
                            "tools": [{"name": tool_name, "version": "1"}],
                        },
                    )
                )["work"]
                assert work["phase"] == phase and work["operation_id"] == operation["operation_id"]
                if phase == "execute":
                    post = worker._post

                    async def drop_result(route, payload):
                        if route == "/v2/workers/result":
                            raise httpx.ConnectError("lost worker result")
                        return await post(route, payload)

                    worker._post = drop_result
                    with pytest.raises(httpx.ConnectError):
                        await worker._run_claim(work)
                else:
                    await worker._run_claim(work)

    operation = {}
    async with httpx.AsyncClient(base_url=api) as client:
        try:
            await run_attempt("execute")
            with SessionLocal.begin() as session:
                record = session.get(Operation, operation["operation_id"])
                assert record.status == "DISPATCHED"
                record.lease_until = utcnow() - timedelta(seconds=2)
            with SessionLocal.begin() as session:
                recover_expired_work(session)
            await run_attempt("query")
            final = (await client.get("/v2/tool-calls/" + operation["operation_id"])).json()
            assert final["status"] == ("UNKNOWN" if lost_before_save else "SUCCEEDED")
            assert final["dispatched_attempt_count"] == 1
            assert final["reconcile_attempt_count"] == 1
            if not lost_before_save:
                assert final["result"]["cost_micros"] == 16
            assert len(requests) == 1
        finally:
            if operation:
                with SessionLocal.begin() as session:
                    session.execute(delete(Task).where(Task.task_id == operation["task_id"]))


def test_runtime_exposes_only_versioned_tool_calls_and_long_polling():
    from app.tool_gateway import app as gateway
    from app.worker_api import ClaimWorkerRequest

    assert set(app.openapi()["paths"]) == {
        "/health",
        "/metrics",
        "/v2/tool-calls",
        "/v2/tool-calls/{operation_id}",
        "/v2/workers/register",
        "/v2/workers/claim",
        "/v2/workers/dispatched",
        "/v2/workers/heartbeat",
        "/v2/workers/result",
    }
    assert set(gateway.openapi()["paths"]) == {
        "/health",
        "/v2/tools/{tool_name}/execute",
        "/v2/tools/{tool_name}/reconcile",
    }
    schema = app.openapi()["components"]["schemas"]
    assert "version" in schema["ToolCallRequest"]["required"]
    options = ClaimWorkerRequest.model_json_schema()["properties"]["wait_seconds"]
    assert (options["minimum"], options["default"], options["maximum"]) == (1, 15, 30)
