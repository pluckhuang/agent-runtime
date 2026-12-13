"""Independent process wrapper for the real asynchronous order Worker demo."""

from __future__ import annotations

import asyncio
import os
from functools import wraps
from pathlib import Path

from examples.order_worker import AsyncCreateOrderInput, build_worker
from production_runtime_sdk import ToolContext


async def main() -> None:
    worker, order_api = build_worker()
    marker = os.getenv("BLOCK_AFTER_SUBMIT_MARKER")
    if marker:
        # Wrap the actual demo handler. It will first POST to the real order
        # service and receive 202, then pause before ToolWorker reports PENDING
        # to Runtime. The parent test SIGKILLs this independent process here.
        tool = worker._tools[("order.create_async", "1")]
        execute = tool.execute_handler

        @wraps(execute)
        async def pause_after_acceptance(arguments: AsyncCreateOrderInput, context: ToolContext):
            result = await execute(arguments, context)
            Path(marker).write_text("accepted", encoding="utf-8")
            await asyncio.Event().wait()
            return result

        tool.execute_handler = pause_after_acceptance

    try:
        await worker.run()
    finally:
        await order_api.aclose()
        await worker.aclose()


if __name__ == "__main__":
    asyncio.run(main())
