"""Business-owned worker for the asynchronous order service demo.

Run with ``python -m examples.order_worker``. The function code and order
service credentials stay in this process; the Runtime only sends JSON work.
"""
from __future__ import annotations

import asyncio
import os
from typing import Annotated, Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from pydantic import field_validator

from production_runtime_sdk import ToolContext, ToolResult, ToolWorker

Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
Sku = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]


class OrderLine(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    sku: Sku
    quantity: Annotated[int, Field(ge=1, le=100_000)]
    unit_price_minor: Annotated[int, Field(ge=0, le=9_000_000_000_000)]


class AsyncCreateOrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    business_order_number: Identifier
    customer_id: Identifier
    currency: Annotated[str, Field(min_length=3, max_length=3)]
    items: Annotated[list[OrderLine], Field(min_length=1, max_length=100)]

    @field_validator("currency")
    @classmethod
    def uppercase_currency(cls, value: str) -> str:
        normalized = value.upper()
        if not normalized.isascii() or not normalized.isalpha():
            raise ValueError("currency must be a three-letter alphabetic code")
        return normalized


def build_worker() -> tuple[ToolWorker, httpx.AsyncClient]:
    runtime = ToolWorker(
        os.getenv("RUNTIME_BASE_URL", "http://127.0.0.1:8000"),
        os.getenv("RUNTIME_WORKER_ID", "order-worker-1"),
        api_key=os.getenv("RUNTIME_WORKER_TOKEN"),
        long_poll_seconds=int(os.getenv("RUNTIME_LONG_POLL_SECONDS", "15")),
        poll_interval=float(os.getenv("RUNTIME_WORKER_POLL_SECONDS", "0.25")),
        heartbeat_interval=float(os.getenv("RUNTIME_WORKER_HEARTBEAT_SECONDS", "5")),
    )
    order_api = httpx.AsyncClient(
        base_url=os.getenv("ORDER_SERVICE_BASE_URL", "http://127.0.0.1:8005").rstrip("/"),
        headers={
            "Authorization": f"Bearer {os.environ['ORDER_API_TOKEN']}",
            "X-Tenant-Id": os.getenv("ORDER_TENANT_ID", "default"),
        },
        timeout=float(os.getenv("ORDER_REQUEST_TIMEOUT_SECONDS", "5")),
        trust_env=False,
    )

    @runtime.tool("order.create_async")
    async def create_order(arguments: AsyncCreateOrderInput, context: ToolContext) -> ToolResult:
        """Submit once. Runtime will call query_order after this point."""
        response = await order_api.post(
            "/async/orders",
            json=arguments.model_dump(mode="json"),
            headers={"X-Operation-Id": context.operation_id},
        )
        response.raise_for_status()
        accepted = response.json()
        if accepted.get("business_order_number") != arguments.business_order_number:
            return ToolResult.unknown(
                {"message": "Order service accepted a different business order number"},
                {"business_order_number": arguments.business_order_number},
            )
        return ToolResult.pending(
            {"business_order_number": arguments.business_order_number},
            next_poll_seconds=1,
        )

    @create_order.query
    async def query_order(
        arguments: AsyncCreateOrderInput,
        context: ToolContext,
        query_context: Any,
    ) -> ToolResult:
        """Translate the Order Service's states into Runtime's final states."""
        business_order_number = arguments.business_order_number
        response = await order_api.get(
            "/async/orders/by-number",
            params={"business_order_number": business_order_number},
        )
        if response.status_code == 404:
            # Absence does not prove the original HTTP request never arrived.
            # Keep looking; never call POST again from this query path.
            return ToolResult.unknown(
                {"message": "Order request is not visible yet"},
                {"business_order_number": business_order_number},
            )
        response.raise_for_status()
        state = response.json()
        if state.get("operation_id") != context.operation_id:
            return ToolResult.failed(
                {"code": "BUSINESS_ORDER_NUMBER_CONFLICT", "message": "Order number belongs to another operation"}
            )
        if state.get("status") == "CREATED":
            return ToolResult.succeeded(state["result"])
        if state.get("status") == "FAILED":
            return ToolResult.failed(state.get("error") or {"message": "Order creation failed"})
        if state.get("status") in {"PENDING", "PROCESSING", "ACCEPTED"}:
            return ToolResult.pending(
                {"business_order_number": business_order_number},
                next_poll_seconds=1,
            )
        return ToolResult.unknown(
            {"message": f"Unrecognized order status: {state.get('status')}"},
            {"business_order_number": business_order_number},
        )

    return runtime, order_api


async def main() -> None:
    worker, order_api = build_worker()
    try:
        await worker.run()
    finally:
        await order_api.aclose()
        await worker.aclose()


if __name__ == "__main__":
    asyncio.run(main())
