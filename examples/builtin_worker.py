"""Default SDK tools. Runtime checks gateway evidence before updating state."""

import asyncio
import os
import socket
from dataclasses import asdict

from production_runtime_sdk import ToolContext, ToolResult, ToolWorker

from app.tool_adapters import ToolCallContext, make_adapter
from app.tool_registry import TOOL_REGISTRY, ToolDefinition


def attach(worker: ToolWorker, definition: ToolDefinition) -> None:
    adapter = make_adapter(
        definition.name,
        business_base_url=os.environ["BUSINESS_BASE_URL"],
        gateway_base_url=os.environ["TOOL_GATEWAY_BASE_URL"],
        gateway_shared_token=os.environ["TOOL_GATEWAY_SHARED_TOKEN"],
    )

    async def invoke(method, arguments, context):
        call = ToolCallContext(
            **asdict(context), tool_name=definition.name, arguments=arguments.model_dump(mode="json")
        )
        response = await asyncio.to_thread(method, call)
        # The adapter completed. Only the server can decide whether this
        # proves business success or permits another submission.
        return ToolResult.succeeded(asdict(response))

    @worker.tool(definition.name, version=definition.contract_version, input_model=definition.input_model)
    async def execute(arguments, context: ToolContext):
        return await invoke(adapter.execute, arguments, context)

    @execute.query
    async def query(arguments, context: ToolContext):
        return await invoke(adapter.reconcile, arguments, context)


async def main():
    worker = ToolWorker(
        os.environ["RUNTIME_BASE_URL"],
        f"builtin:{socket.gethostname()}",
        api_key=os.environ["RUNTIME_BUILTIN_TOKEN"],
        long_poll_seconds=int(os.getenv("RUNTIME_LONG_POLL_SECONDS", "15")),
    )
    for definition in TOOL_REGISTRY.values():
        attach(worker, definition)
    try:
        await worker.run()
    finally:
        await worker.aclose()


if __name__ == "__main__":
    asyncio.run(main())
