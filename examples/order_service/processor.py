"""Persistent asynchronous order processor for the demo business service."""

from __future__ import annotations

import logging
import os
import time

from sqlalchemy import select

from examples.order_service.db import SessionLocal, init_db
from examples.order_service.models import AsyncOrderRequest, Order, OrderItem, utcnow
from examples.order_service.serialization import order_response

logger = logging.getLogger("order-processor")


def process_one() -> bool:
    """Create one accepted order and persist its final status in one transaction.

    The row lock lets multiple processor replicas work safely. A crash before
    commit rolls back both the order insert and the request's terminal status,
    so another processor can resume the durable PENDING request.
    """
    with SessionLocal.begin() as session:
        request = session.scalar(
            select(AsyncOrderRequest)
            .where(
                AsyncOrderRequest.status == "PENDING",
                AsyncOrderRequest.available_at <= utcnow(),
            )
            .order_by(AsyncOrderRequest.created_at)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if request is None:
            return False

        values = request.request_json
        if values["currency"] not in {"USD", "EUR", "CNY"}:
            request.status = "FAILED"
            request.error_json = {
                "code": "UNSUPPORTED_CURRENCY",
                "message": "This order service supports USD, EUR, and CNY",
            }
            request.updated_at = utcnow()
            return True

        items = values["items"]
        line_totals = [line["quantity"] * line["unit_price_minor"] for line in items]
        total_minor = sum(line_totals)
        if total_minor > 9_000_000_000_000_000_000:
            request.status = "FAILED"
            request.error_json = {
                "code": "ORDER_TOTAL_TOO_LARGE",
                "message": "Order total exceeds the supported amount",
            }
            request.updated_at = utcnow()
            return True
        order = Order(
            order_id=request.order_id,
            tenant_id=request.tenant_id,
            operation_id=request.operation_id,
            customer_id=values["customer_id"],
            currency=values["currency"],
            total_minor=total_minor,
            status="CREATED",
            created_at=utcnow(),
            items=[
                OrderItem(
                    line_no=index,
                    sku=line["sku"],
                    quantity=line["quantity"],
                    unit_price_minor=line["unit_price_minor"],
                    line_total_minor=line_totals[index - 1],
                )
                for index, line in enumerate(items, start=1)
            ],
        )
        session.add(order)
        session.flush()
        request.result_json = order_response(order)
        request.status = "CREATED"
        request.updated_at = utcnow()
        return True


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    init_db()
    poll_interval = float(os.getenv("ORDER_PROCESSOR_POLL_SECONDS", "0.1"))
    if poll_interval <= 0:
        raise ValueError("ORDER_PROCESSOR_POLL_SECONDS must be positive")
    logger.info("Order processor started")
    while True:
        try:
            if process_one():
                continue
            time.sleep(poll_interval)
        except Exception:
            # The request row remains PENDING if its transaction did not
            # commit. Retrying it is safe because the order and final status
            # are committed together under its locked business number.
            logger.exception("Order processor transaction failed")
            time.sleep(max(poll_interval, 0.5))


if __name__ == "__main__":
    main()
