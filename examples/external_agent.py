"""An external Agent process using Runtime for one durable tool call.

A real Agent can decide tool and arguments from an LLM tool-call response. It
must persist the same logical CALL_KEY across its own retries/restarts.
"""
import asyncio
import json
import os

from production_runtime_sdk import AsyncRuntimeClient, RuntimeWaitTimeout, ToolCallFailed


async def main() -> None:
    base_url = os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000")
    call_key = os.getenv("CALL_KEY", "example-order-001")
    arguments = {
        "customer_id": "customer-42",
        "currency": "USD",
        "items": [{"sku": "sku-1", "quantity": 2, "unit_price_minor": 1299}],
    }
    try:
        async with AsyncRuntimeClient(base_url) as runtime:
            result = await runtime.call(tool="order.create", version="1", call_key=call_key,
                                        arguments=arguments, timeout=60)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except RuntimeWaitTimeout as error:
        print(f"Still running or unresolved: operation_id={error.operation_id}, status={error.status}")
        print("Query this operation or retry the same tool, call_key, and arguments.")
        raise SystemExit(2) from error
    except ToolCallFailed as error:
        print(f"Tool call failed: operation_id={error.operation_id}, error={error.error}")
        raise SystemExit(1) from error


if __name__ == "__main__":
    asyncio.run(main())
