"""Pause a default SDK tool at a specified failure boundary until SIGKILL."""

import asyncio
import os
import sys
from pathlib import Path

from production_runtime_sdk import ToolWorker

from app.tool_registry import TOOL_REGISTRY
from examples.builtin_worker import attach
from tests.default_tools import API_URL, callback


async def main():
    phase, operation_id, marker, tool = sys.argv[1:]
    worker = ToolWorker(API_URL, f"builtin:crash-{phase}", api_key=os.environ["RUNTIME_BUILTIN_TOKEN"])
    definition = TOOL_REGISTRY[tool]
    attach(worker, definition)
    async with worker:
        result = await worker._post(
            "/v1/workers/claim",
            {"worker_id": worker.worker_id, "tools": [{"name": tool, "version": definition.contract_version}]},
        )
        work = result["work"]
        assert work["operation_id"] == operation_id
        if phase == "after_remote_response":
            original_post = worker._post

            async def pause_before_report(route, payload):
                if route == "/v1/workers/result":
                    assert payload["result"]["status_code"] in (200, 201)
                    Path(marker).write_text(work["attempt_id"])
                    await asyncio.Event().wait()
                return await original_post(route, payload)

            worker._post = pause_before_report
            await worker._run_claim(work)
            raise AssertionError("expected a successful response before termination")
        if phase == "dispatched":
            response = await asyncio.to_thread(callback, work, "dispatched")
            response.raise_for_status()
        else:
            assert phase == "claimed"
        Path(marker).write_text(work["attempt_id"])
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
