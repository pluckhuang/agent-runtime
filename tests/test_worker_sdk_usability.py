"""Local SDK tests: tool declaration, schema inference, and status mapping."""
from __future__ import annotations

import json
from uuid import uuid4

import httpx
import pytest
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict

from production_runtime_sdk import ToolContext, ToolResult, ToolWorker


class Coordinates(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    latitude: float
    longitude: float


class Destination(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str
    coordinates: Coordinates


def _work(*, phase: str, query_context=None, tool: str = "shipping.quote") -> dict:
    return {
        "operation_id": str(uuid4()),
        "attempt_id": str(uuid4()),
        "task_id": str(uuid4()),
        "tenant_id": "tenant-test",
        "worker_id": "sdk-test-worker",
        "operation_fencing_token": 1,
        "task_fencing_token": 2,
        "phase": phase,
        "tool": tool,
        "version": "1",
        "arguments": (
            {"order_number": "business-42"}
            if tool != "shipping.quote"
            else {
                "order_number": "business-42",
                "destination": {
                    "name": "Warehouse",
                    "coordinates": {"latitude": 31.2, "longitude": 121.5},
                },
            }
        ),
        "idempotency_key": "runtime-key-1",
        "query_context": query_context,
        "lease_until": "2030-01-01T00:00:00",
    }


@pytest.mark.asyncio
async def test_decorator_infers_multifield_schema_and_injects_runtime_context():
    requests: list[tuple[str, dict]] = []

    async def fake_runtime(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content or b"{}")
        requests.append((request.url.path, body))
        if request.url.path == "/v2/workers/register":
            return httpx.Response(200, json={"registered": [{"name": "shipping.quote", "version": "1"}]})
        if request.url.path.endswith("/dispatched"):
            return httpx.Response(200, json={"ok": True})
        if request.url.path.endswith("/result"):
            return httpx.Response(200, json={"status": body["state"]})
        if request.url.path.endswith("/heartbeat"):
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404)

    worker = ToolWorker(
        "http://runtime.test",
        "sdk-test-worker",
        transport=httpx.MockTransport(fake_runtime),
        heartbeat_interval=60,
    )
    execute_seen: dict = {}
    query_seen: dict = {}

    @worker.tool("shipping.quote")
    async def create_quote(order_number: str, destination: Destination, ctx: ToolContext):
        execute_seen.update(
            {
                "order_number": order_number,
                "destination": destination,
                "context": ctx,
            }
        )
        return ToolResult.pending({"quote_id": "quote-1"}, next_poll_seconds=1)

    @create_quote.query
    async def query_quote(
        order_number: str,
        destination: Destination,
        ctx: ToolContext,
        query_context: dict,
    ):
        query_seen.update(
            {
                "order_number": order_number,
                "destination": destination,
                "context": ctx,
                "query_context": query_context,
            }
        )
        return ToolResult.succeeded({"quote_id": query_context["quote_id"], "status": "READY"})

    try:
        await worker.register()
        registration = requests[0][1]["tools"][0]
        assert registration["name"] == "shipping.quote"
        assert registration["version"] == "1"
        schema = registration["input_schema"]
        assert set(schema["properties"]) == {"order_number", "destination"}
        assert set(schema["required"]) == {"order_number", "destination"}
        assert schema["$defs"]["Destination"]["properties"]["coordinates"]["$ref"].startswith("#/$defs/")
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema).validate(_work(phase="execute")["arguments"])

        execute_work = _work(phase="execute")
        await worker._run_claim(execute_work)
        assert execute_seen["order_number"] == "business-42"
        assert isinstance(execute_seen["destination"], Destination)
        assert execute_seen["destination"].coordinates.latitude == 31.2
        assert execute_seen["context"].operation_id == execute_work["operation_id"]
        assert execute_seen["context"].idempotency_key == "runtime-key-1"
        execute_result = requests[-1][1]
        assert execute_result["state"] == "PENDING"
        assert execute_result["query_context"] == {"quote_id": "quote-1"}

        query_work = _work(phase="query", query_context={"quote_id": "quote-1"})
        await worker._run_claim(query_work)
        assert query_seen["order_number"] == "business-42"
        assert isinstance(query_seen["destination"], Destination)
        assert query_seen["context"].operation_id == query_work["operation_id"]
        assert query_seen["query_context"] == {"quote_id": "quote-1"}
        assert requests[-1][1]["state"] == "SUCCEEDED"
        assert requests[-1][1]["result"] == {"quote_id": "quote-1", "status": "READY"}
    finally:
        await worker.aclose()


@pytest.mark.asyncio
async def test_async_query_tool_must_return_explicit_tool_result():
    results = []

    async def fake_runtime(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content or b"{}")
        if request.url.path.endswith("/dispatched"):
            return httpx.Response(200, json={"ok": True})
        if request.url.path.endswith("/result"):
            results.append(body)
            return httpx.Response(200, json={"status": body["state"]})
        return httpx.Response(200, json={"ok": True})

    worker = ToolWorker("http://runtime.test", "async-result-test", transport=httpx.MockTransport(fake_runtime))

    @worker.tool("shipping.pending")
    async def submit(order_number: str, ctx: ToolContext):
        return {"status": "accepted", "order_number": order_number}

    @submit.query
    async def query(order_number: str, ctx: ToolContext, query_context: dict):
        return {"status": "complete", "order_number": order_number}

    try:
        await worker._run_claim(_work(phase="execute", tool="shipping.pending"))
        # A plain 202-style dictionary cannot prove that an @query operation is
        # complete. The SDK converts the missing explicit outcome to UNKNOWN.
        assert results[-1]["state"] == "UNKNOWN"
        assert results[-1]["error"]["type"] == "TypeError"

        # Query handlers also have to classify the business status explicitly.
        await worker._run_claim(
            _work(phase="query", query_context={"request_id": "r-1"}, tool="shipping.pending")
        )
        assert results[-1]["state"] == "UNKNOWN"
        assert results[-1]["error"]["type"] == "TypeError"
    finally:
        await worker.aclose()


def test_sync_business_handler_is_rejected_during_registration():
    worker = ToolWorker("http://runtime.test", "sync-handler-test")
    try:
        with pytest.raises(TypeError, match="must be async"):

            @worker.tool("shipping.sync")
            def handler(order_number: str):
                return {"order_number": order_number}
    finally:
        # No async client was entered, but close it cleanly for resource checks.
        import asyncio

        asyncio.run(worker.aclose())


@pytest.mark.asyncio
async def test_one_shot_async_handler_can_return_a_plain_result():
    results = []

    async def fake_runtime(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content or b"{}")
        if request.url.path.endswith("/dispatched"):
            return httpx.Response(200, json={"ok": True})
        if request.url.path.endswith("/result"):
            results.append(body)
        return httpx.Response(200, json={"ok": True})

    worker = ToolWorker("http://runtime.test", "one-shot-test", transport=httpx.MockTransport(fake_runtime))

    @worker.tool("shipping.lookup")
    async def lookup(order_number: str):
        return {"tracking_number": f"track-{order_number}"}

    try:
        await worker._run_claim(_work(phase="execute", tool="shipping.lookup"))
        assert results[-1]["state"] == "SUCCEEDED"
        assert results[-1]["result"] == {"tracking_number": "track-business-42"}
    finally:
        await worker.aclose()


@pytest.mark.asyncio
async def test_missing_dispatch_acknowledgement_never_invokes_handler():
    requests = []
    calls = []

    def empty_reply(request):
        requests.append(request.url.path)
        return httpx.Response(204)

    worker = ToolWorker("http://runtime.test", "worker", transport=httpx.MockTransport(empty_reply))

    @worker.tool("shipping.lookup")
    async def lookup(order_number: str):
        calls.append(order_number)

    try:
        await worker._run_claim(_work(phase="execute", tool="shipping.lookup"))
        assert calls == []
        assert requests == ["/v2/workers/dispatched"]
    finally:
        await worker.aclose()


@pytest.mark.asyncio
async def test_wait_reports_manual_reconciliation_after_server_query_window():
    from production_runtime_sdk import AsyncRuntimeClient, ToolCallUnresolved

    def unresolved(request):
        assert request.method == "GET"
        return httpx.Response(200, json={"status": "UNKNOWN", "automatic_query_stopped": True})

    async with AsyncRuntimeClient(transport=httpx.MockTransport(unresolved)) as runtime:
        with pytest.raises(ToolCallUnresolved) as error:
            await runtime.wait("op-1", timeout=1)
        assert error.value.operation_id == "op-1"


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [0, -1, float("nan")])
async def test_invalid_timeout_does_not_submit_work(timeout):
    from production_runtime_sdk import AsyncRuntimeClient

    def unexpected_submit(request):
        pytest.fail("invalid wait parameters must not create a durable operation")

    async with AsyncRuntimeClient(transport=httpx.MockTransport(unexpected_submit)) as runtime:
        with pytest.raises(ValueError, match="timeout"):
            await runtime.call(tool="shipping.quote", version="1", call_key="test", arguments={}, timeout=timeout)


@pytest.mark.asyncio
async def test_worker_claim_uses_long_poll_and_extends_only_its_http_timeout():
    import asyncio

    stop = asyncio.Event()
    seen = []

    async def runtime(request):
        body = json.loads(request.content)
        seen.append((request.url.path, body.get("wait_seconds"), request.extensions["timeout"]["read"]))
        if request.url.path == "/v2/workers/claim":
            stop.set()
            return httpx.Response(200, json={"work": None})
        return httpx.Response(200, json={})

    worker = ToolWorker("http://runtime.test", "long-poll", transport=httpx.MockTransport(runtime))

    @worker.tool("measure")
    async def measure(text: str):
        return {"size": len(text)}

    try:
        await asyncio.wait_for(worker.run(stop_event=stop), timeout=2)
    finally:
        await worker.aclose()
    assert seen == [("/v2/workers/register", None, 10), ("/v2/workers/claim", 15, 25)]
    with pytest.raises(ValueError, match="long_poll_seconds"):
        ToolWorker("http://runtime.test", "invalid", long_poll_seconds=0)
