"""Drive individual SDK attempts over HTTP so tests control crash timing."""

import asyncio
import os

import httpx
from production_runtime_sdk import ToolWorker
from sqlalchemy import func, text, update

from app.models import Operation
from app.tool_registry import TOOL_REGISTRY
from examples.builtin_worker import attach

API_URL = os.getenv("ORDER_RUNTIME_API_URL", "http://test-api:8000")


def post_worker(route, body):
    return httpx.post(
        f"{API_URL}/v2/workers/{route}",
        headers={"Authorization": f"Bearer {os.environ['RUNTIME_BUILTIN_TOKEN']}"},
        json=body,
        timeout=10,
    )


def claim_tool(tool, name="test"):
    response = post_worker(
        "claim",
        {
            "worker_id": f"builtin:{name}",
            "wait_seconds": 1,
            "tools": [{"name": tool, "version": TOOL_REGISTRY[tool].contract_version}],
        },
    )
    response.raise_for_status()
    return response.json()["work"]


def callback(work, route, **fields):
    identity = {
        key: work[key]
        for key in (
            "operation_id",
            "attempt_id",
            "worker_id",
            "operation_fencing_token",
            "task_fencing_token",
        )
    }
    return post_worker(route, {**identity, **fields})


def execute_claim(work):
    async def run():
        worker = ToolWorker(API_URL, work["worker_id"], api_key=os.environ["RUNTIME_BUILTIN_TOKEN"])
        attach(worker, TOOL_REGISTRY[work["tool"]])
        async with worker:
            await worker._run_claim(work)

    asyncio.run(run())


def run_next(tool, name="test"):
    work = claim_tool(tool, name)
    if work is None:
        return False
    execute_claim(work)
    return True


def expire_lease(factory, operation_id):
    # Tests use the real server lease interval. Advance the deadline only for
    # the stopped process, without shortening the lease of a live SDK Worker.
    with factory.begin() as session:
        session.execute(
            update(Operation)
            .where(Operation.operation_id == operation_id)
            .values(lease_until=func.timestampadd(text("SECOND"), -1, func.utc_timestamp()))
        )
