"""Code-owned tool contracts for the runtime and controlled gateway.

Tool arguments never contain a destination URL. The immutable tool manifest
selects from this registry, while the adapter decides the fixed destination.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Type
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError


class StrictToolInput(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        strict=True,
        str_strip_whitespace=True,
    )


class CustomerReadInput(StrictToolInput):
    customer_id: str = Field(min_length=1, max_length=200)


class OrderReadInput(StrictToolInput):
    order_id: str = Field(min_length=1, max_length=200)


class PaymentReadInput(StrictToolInput):
    order_id: str = Field(min_length=1, max_length=200)


class OrderItemInput(StrictToolInput):
    sku: str = Field(min_length=1, max_length=120)
    quantity: int = Field(ge=1, le=100_000)
    unit_price_minor: int = Field(ge=0, le=9_000_000_000_000)


class CreateOrderInput(StrictToolInput):
    customer_id: str = Field(min_length=1, max_length=200)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    items: list[OrderItemInput] = Field(min_length=1, max_length=100)


@dataclass(frozen=True)
class ToolDefinition:
    name: str
    input_model: Type[BaseModel]
    adapter: str
    contract_version: str
    idempotent: bool = False
    # Retries are enabled only when the adapter has a durable absence lookup
    # and the registered contract promises permanent key/body binding.
    max_safe_retries: int = 0
    gateway_route: str | None = None

    @property
    def safe_retry_on_absence(self) -> bool:
        return self.max_safe_retries > 0


TOOL_REGISTRY: dict[str, ToolDefinition] = {
    "get_customer": ToolDefinition(
        name="get_customer",
        input_model=CustomerReadInput,
        adapter="business_http",
        contract_version="1",
    ),
    "get_order": ToolDefinition(
        name="get_order",
        input_model=OrderReadInput,
        adapter="business_http",
        contract_version="1",
    ),
    "get_payment": ToolDefinition(
        name="get_payment",
        input_model=PaymentReadInput,
        adapter="business_http",
        contract_version="1",
    ),
    "order.create": ToolDefinition(
        name="order.create",
        input_model=CreateOrderInput,
        adapter="tool_gateway",
        contract_version="1",
        idempotent=True,
        max_safe_retries=4,
        gateway_route="order.create",
    ),
}


class UnknownToolError(ValueError):
    pass


class InvalidToolArguments(ValueError):
    pass


def get_tool_definition(tool_name: str) -> ToolDefinition:
    try:
        return TOOL_REGISTRY[tool_name]
    except KeyError as exc:
        raise UnknownToolError(f"tool is not registered: {tool_name}") from exc


def validate_tool_arguments(tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """Validate a payload and return its canonical JSON representation."""
    definition = get_tool_definition(tool_name)
    try:
        validated = definition.input_model.model_validate(arguments)
    except ValidationError as exc:
        raise InvalidToolArguments(str(exc)) from exc
    return validated.model_dump(mode="json")


def order_create_result_matches(
    operation_id: str,
    arguments: dict[str, Any],
    result: Any,
) -> bool:
    """Check that an HTTP result proves this exact order was created.

    A successful HTTP status alone is not evidence of a committed order. Keep
    this check next to the registered input contract so both normal execution
    and reconciliation use the same normalized values.
    """
    if not isinstance(result, dict):
        return False
    try:
        expected = validate_tool_arguments("order.create", arguments)
        order_id = result.get("order_id")
        if not isinstance(order_id, str):
            return False
        UUID(order_id)
    except (ValueError, TypeError):
        return False

    if (
        result.get("operation_id") != operation_id
        or result.get("status") != "CREATED"
        or result.get("customer_id") != expected["customer_id"]
        or result.get("currency") != expected["currency"]
    ):
        return False

    items = result.get("items")
    if not isinstance(items, list) or len(items) != len(expected["items"]):
        return False

    expected_total = 0
    for expected_item, actual_item in zip(expected["items"], items, strict=True):
        if not isinstance(actual_item, dict):
            return False
        quantity = expected_item["quantity"]
        unit_price_minor = expected_item["unit_price_minor"]
        line_total_minor = quantity * unit_price_minor
        expected_total += line_total_minor
        if (
            actual_item.get("sku") != expected_item["sku"]
            or type(actual_item.get("quantity")) is not int
            or actual_item["quantity"] != quantity
            or type(actual_item.get("unit_price_minor")) is not int
            or actual_item["unit_price_minor"] != unit_price_minor
            or type(actual_item.get("line_total_minor")) is not int
            or actual_item["line_total_minor"] != line_total_minor
        ):
            return False

    return (
        type(result.get("total_minor")) is int
        and result["total_minor"] == expected_total
    )


def manifest_allows_tool(manifest: dict[str, Any], tool_name: str) -> bool:
    """Check the frozen tool manifest against this static registry version."""
    try:
        definition = get_tool_definition(tool_name)
    except UnknownToolError:
        return False

    return (
        manifest.get("execution_mode") == "external_tool"
        and manifest.get("tools") == [{"tool_id": tool_name, "version": definition.contract_version}]
    )


def classify_response(tool_name, operation_id, arguments, status_code, payload, error) -> str:
    """Classify an SDK execution using the pinned HTTP contract."""
    if tool_name == "order.create":
        if (error is None and status_code in (200, 201)
                and order_create_result_matches(operation_id, arguments, payload)):
            return "SUCCEEDED"
        if status_code == 409:
            return "UNKNOWN"
    elif error is None and status_code is not None and 200 <= status_code < 300:
        return "SUCCEEDED"
    if status_code in {400, 401, 403, 404, 409, 422}:
        return "FAILED"
    return "UNKNOWN"
