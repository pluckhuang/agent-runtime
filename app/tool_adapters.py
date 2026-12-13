"""HTTPX adapters for the code-owned Tool Registry."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import quote

import httpx

from app.tool_registry import get_tool_definition, validate_tool_arguments


@dataclass(frozen=True)
class ToolCallContext:
    tool_name: str
    operation_id: str
    task_id: str
    tenant_id: str
    attempt_id: str
    worker_id: str
    operation_fencing_token: int
    task_fencing_token: int
    idempotency_key: str
    arguments: dict[str, Any]


@dataclass(frozen=True)
class ToolHttpResponse:
    status_code: int
    payload: dict[str, Any]


class ToolAdapter(Protocol):
    safe_retry_on_absence: bool

    def execute(self, context: ToolCallContext) -> ToolHttpResponse: ...

    def reconcile(self, context: ToolCallContext) -> ToolHttpResponse: ...


class _HttpxAdapter:
    def __init__(self, *, timeout: float = 15.0) -> None:
        self.timeout = timeout

    def _request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        json_body: dict[str, Any] | None = None,
    ) -> ToolHttpResponse:
        # Do not inherit shell proxy variables or follow redirects to a different host.
        with httpx.Client(
            timeout=self.timeout,
            follow_redirects=False,
            trust_env=False,
        ) as client:
            response = client.request(method, url, headers=headers, json=json_body)
        try:
            value = response.json()
        except ValueError:
            value = {"body": response.text[:4000]}
        payload = value if isinstance(value, dict) else {"value": value}
        return ToolHttpResponse(response.status_code, payload)


class BusinessHttpAdapter(_HttpxAdapter):
    """HTTP adapter for registered read-only tools."""

    safe_retry_on_absence = False

    def __init__(self, base_url: str, *, timeout: float = 15.0) -> None:
        super().__init__(timeout=timeout)
        self.base_url = base_url.rstrip("/")

    def execute(self, context: ToolCallContext) -> ToolHttpResponse:
        definition = get_tool_definition(context.tool_name)
        if definition.adapter != "business_http":
            raise ValueError("tool is not mapped to the business HTTP adapter")
        arguments = validate_tool_arguments(context.tool_name, context.arguments)
        return self._request(
            "POST",
            f"{self.base_url}/tools/{quote(context.tool_name, safe='')}",
            headers=_external_headers(context),
            json_body=arguments,
        )

    def reconcile(self, context: ToolCallContext) -> ToolHttpResponse:
        definition = get_tool_definition(context.tool_name)
        if definition.adapter != "business_http":
            raise ValueError("tool is not mapped to the business HTTP adapter")
        return self._request(
            "GET",
            f"{self.base_url}/operations/{quote(context.idempotency_key, safe='')}",
            headers=_external_headers(context),
        )


class GatewayAdapter(_HttpxAdapter):
    """Worker adapter for registered writes, sent only through Tool Gateway."""

    def __init__(
        self,
        base_url: str,
        shared_token: str,
        *,
        timeout: float = 15.0,
    ) -> None:
        super().__init__(timeout=timeout)
        self.base_url = base_url.rstrip("/")
        self.shared_token = shared_token

    @property
    def safe_retry_on_absence(self) -> bool:
        return get_tool_definition("order.create").safe_retry_on_absence

    def execute(self, context: ToolCallContext) -> ToolHttpResponse:
        definition = get_tool_definition(context.tool_name)
        if definition.adapter != "tool_gateway" or not definition.gateway_route:
            raise ValueError("tool is not registered for the controlled gateway")
        arguments = validate_tool_arguments(context.tool_name, context.arguments)
        return self._request(
            "POST",
            self._route(definition.gateway_route, "execute"),
            headers=self._headers(),
            json_body=_gateway_payload(context, arguments),
        )

    def reconcile(self, context: ToolCallContext) -> ToolHttpResponse:
        definition = get_tool_definition(context.tool_name)
        if definition.adapter != "tool_gateway" or not definition.gateway_route:
            raise ValueError("tool is not registered for the controlled gateway")
        arguments = validate_tool_arguments(context.tool_name, context.arguments)
        return self._request(
            "POST",
            self._route(definition.gateway_route, "reconcile"),
            headers=self._headers(),
            json_body=_gateway_payload(context, arguments),
        )

    def _route(self, registered_route: str, operation: str) -> str:
        return (
            f"{self.base_url}/v1/tools/"
            f"{quote(registered_route, safe='.')}/{operation}"
        )

    def _headers(self) -> dict[str, str]:
        if not self.shared_token:
            raise RuntimeError("TOOL_GATEWAY_SHARED_TOKEN is not configured")
        return {
            "Authorization": f"Bearer {self.shared_token}",
            "Content-Type": "application/json",
        }


def _external_headers(context: ToolCallContext) -> dict[str, str]:
    return {
        "Idempotency-Key": context.idempotency_key,
        "X-Operation-Id": context.operation_id,
        "X-Tenant-Id": context.tenant_id,
    }


def _gateway_payload(
    context: ToolCallContext,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    return {
        "operation_id": context.operation_id,
        "attempt_id": context.attempt_id,
        "worker_id": context.worker_id,
        "operation_fencing_token": context.operation_fencing_token,
        "tenant_id": context.tenant_id,
        "idempotency_key": context.idempotency_key,
        "arguments": arguments,
    }


def make_adapter(
    tool_name: str,
    *,
    business_base_url: str,
    gateway_base_url: str,
    gateway_shared_token: str,
    timeout: float = 15.0,
) -> ToolAdapter:
    definition = get_tool_definition(tool_name)
    if definition.adapter == "tool_gateway":
        return GatewayAdapter(gateway_base_url, gateway_shared_token, timeout=timeout)
    if definition.adapter == "business_http":
        return BusinessHttpAdapter(business_base_url, timeout=timeout)
    raise ValueError(f"no adapter registered for tool: {tool_name}")
