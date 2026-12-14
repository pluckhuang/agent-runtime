"""Submit twice with the same key to inspect the recovered receipt."""

import asyncio
import json
import os

from production_runtime_sdk import AsyncRuntimeClient


async def main():
    async with AsyncRuntimeClient(os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000")) as runtime:
        operation = await runtime.submit(
            tool="script.generate",
            version="1",
            call_key=os.getenv("CALL_KEY", "local-summary-001"),
            arguments={
                "text": "订单已受理。工作进程重启后按原单号查到了结果。",
                "model": "local-demo-v1",
                "prompt_version": "summary-v1",
                "max_output_tokens": 128,
                "budget_micros": 500,
                "max_retries": 1,
            },
        )
        result = await runtime.wait(operation["operation_id"], timeout=30)
        print(json.dumps({"operation_id": operation["operation_id"], **result}, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
