"""Strict request and response schemas for the order API."""
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

Sku = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]


class OrderLineInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    sku: Sku
    quantity: Annotated[int, Field(ge=1, le=100_000)]
    unit_price_minor: Annotated[int, Field(ge=0, le=9_000_000_000_000)]


class CreateOrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    customer_id: Identifier
    currency: Annotated[str, Field(min_length=3, max_length=3)]
    items: Annotated[list[OrderLineInput], Field(min_length=1, max_length=100)]

    @field_validator("currency")
    @classmethod
    def uppercase_currency(cls, value: str) -> str:
        normalized = value.upper()
        if not normalized.isascii() or not normalized.isalpha():
            raise ValueError("currency must be a three-letter ISO-style code")
        return normalized


class AsyncCreateOrderInput(CreateOrderInput):
    """Order request with a stable business number known before submission."""

    business_order_number: Identifier


class OrderLine(BaseModel):
    sku: str
    quantity: int
    unit_price_minor: int
    line_total_minor: int


class OrderResponse(BaseModel):
    order_id: str
    operation_id: str
    customer_id: str
    currency: str
    total_minor: int
    status: Literal["CREATED"]
    items: list[OrderLine]
    created_at: datetime
