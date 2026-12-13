"""Shared order response serialization for the API and durable processor."""
from __future__ import annotations

from typing import Any

from app.order_service.models import Order
from app.order_service.schemas import OrderResponse


def order_response(order: Order) -> dict[str, Any]:
    return OrderResponse(
        order_id=order.order_id,
        operation_id=order.operation_id,
        customer_id=order.customer_id,
        currency=order.currency,
        total_minor=order.total_minor,
        status=order.status,
        items=[
            {
                "sku": item.sku,
                "quantity": item.quantity,
                "unit_price_minor": item.unit_price_minor,
                "line_total_minor": item.line_total_minor,
            }
            for item in order.items
        ],
        created_at=order.created_at,
    ).model_dump(mode="json")
