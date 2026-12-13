"""HTTP client. A timeout stops waiting; it does not cancel the operation."""
from __future__ import annotations

import asyncio
import math
import time
from typing import Any

import httpx


def _validate_timeout(timeout: float) -> None:
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be finite and positive")


class ToolCallFailed(RuntimeError):
    def __init__(self, operation_id: str, error: Any):
        super().__init__(f"tool call {operation_id} failed: {error}")
        self.operation_id = operation_id
        self.error = error


class ToolCallUnresolved(RuntimeError):
    """The query window closed without a confirmed business outcome."""

    def __init__(self, operation_id: str, error: Any):
        super().__init__(f"tool call {operation_id} requires manual reconciliation")
        self.operation_id = operation_id
        self.error = error


class RuntimeWaitTimeout(TimeoutError):
    """The caller stopped waiting; use operation_id or the same call_key to resume."""

    def __init__(self, operation_id: str, status: str):
        super().__init__(f"timed out waiting for {operation_id}; last status: {status}")
        self.operation_id = operation_id
        self.status = status


class AsyncRuntimeClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8000", *, api_key: str | None = None,
                 request_timeout: float = 10.0, poll_interval: float = 0.5,
                 transport: httpx.AsyncBaseTransport | None = None):
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._client = httpx.AsyncClient(base_url=base_url.rstrip("/"), headers=headers,
                                         timeout=request_timeout, transport=transport, trust_env=False)
        self.poll_interval = poll_interval

    async def __aenter__(self) -> AsyncRuntimeClient:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def submit(
        self,
        *,
        tool: str,
        call_key: str,
        arguments: dict[str, Any],
        version: str | None = None,
    ) -> dict[str, Any]:
        """Submit or recover the same call using its stable application call_key."""
        body = {"tool": tool, "arguments": arguments}
        if version is not None:
            body["version"] = version
        response = await self._client.post("/v1/tool-calls", headers={"Idempotency-Key": call_key},
                                           json=body)
        response.raise_for_status()
        return response.json()

    async def get(self, operation_id: str) -> dict[str, Any]:
        response = await self._client.get(f"/v1/tool-calls/{operation_id}")
        response.raise_for_status()
        return response.json()

    async def wait(self, operation_id: str, *, timeout: float = 60.0) -> Any:
        _validate_timeout(timeout)
        deadline = time.monotonic() + timeout
        last_status = "UNKNOWN"
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeWaitTimeout(operation_id, last_status)
            try:
                # Bound each GET too; an unreachable Runtime must not make the
                # wait timeout silently last longer than the caller requested.
                async with asyncio.timeout(remaining):
                    state = await self.get(operation_id)
            except TimeoutError as exc:
                raise RuntimeWaitTimeout(operation_id, last_status) from exc
            except httpx.TransportError:
                # A failed status query does not say anything about the tool's
                # outcome. Keep polling until the caller's wait deadline.
                await asyncio.sleep(min(self.poll_interval, max(0.0, deadline - time.monotonic())))
                continue
            last_status = state["status"]
            if last_status == "SUCCEEDED":
                return state["result"]
            if last_status == "UNKNOWN" and state.get("automatic_query_stopped") is True:
                raise ToolCallUnresolved(operation_id, state.get("error"))
            if last_status == "FAILED":
                raise ToolCallFailed(operation_id, state.get("error"))
            await asyncio.sleep(min(self.poll_interval, max(0.0, deadline - time.monotonic())))

    async def call(
        self,
        *,
        tool: str,
        call_key: str,
        arguments: dict[str, Any],
        timeout: float = 60.0,
        version: str | None = None,
    ) -> Any:
        _validate_timeout(timeout)
        operation = await self.submit(
            tool=tool, call_key=call_key, arguments=arguments, version=version
        )
        return await self.wait(operation["operation_id"], timeout=timeout)
