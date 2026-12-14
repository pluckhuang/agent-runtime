"""Strict request and response schemas for the order API."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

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


class OrderLineResponse(BaseModel):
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
    items: list[OrderLineResponse]
    created_at: datetime
