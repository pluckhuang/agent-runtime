"""External Agent example that waits for async order creation to finish."""
from __future__ import annotations

import asyncio
import json
import os

from production_runtime_sdk import AsyncRuntimeClient, RuntimeWaitTimeout, ToolCallFailed, ToolCallUnresolved


async def main() -> None:
    call_key = os.getenv("CALL_KEY", "example-async-order-call-001")
    business_order_number = os.getenv("BUSINESS_ORDER_NUMBER", "example-async-order-001")
    arguments = {
        "business_order_number": business_order_number,
        "customer_id": "customer-42",
        "currency": "USD",
        "items": [{"sku": "sku-1", "quantity": 2, "unit_price_minor": 1299}],
    }
    try:
        async with AsyncRuntimeClient(
            os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000"),
            api_key=os.getenv("RUNTIME_API_KEY"),
        ) as runtime:
            result = await runtime.call(
                tool="order.create_async",
                version="1",
                call_key=call_key,
                arguments=arguments,
                timeout=float(os.getenv("CALL_TIMEOUT_SECONDS", "60")),
            )
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except RuntimeWaitTimeout as error:
        print(
            "Still running or unresolved: "
            f"operation_id={error.operation_id}, status={error.status}, "
            f"call_key={call_key}, business_order_number={business_order_number}"
        )
        print("Query the same operation or retry with the same call key and arguments.")
        raise SystemExit(2) from error
    except ToolCallUnresolved as error:
        print(f"Check order {business_order_number} manually. Runtime operation: {error.operation_id}")
        raise SystemExit(3) from error
    except ToolCallFailed as error:
        print(f"Tool call failed: operation_id={error.operation_id}, error={error.error}")
        raise SystemExit(1) from error


if __name__ == "__main__":
    asyncio.run(main())
