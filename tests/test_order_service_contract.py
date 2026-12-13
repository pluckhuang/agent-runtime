"""HTTP contract checks against the independent MySQL-backed order service.

These tests deliberately require the order-tests Compose service and real MySQL.
They never use SQLite or an in-process ASGI transport.
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session

pytestmark = [pytest.mark.order_integration]


if os.getenv("RUN_ORDER_INTEGRATION") != "1":
    pytest.skip("set RUN_ORDER_INTEGRATION=1 in the isolated order integration profile", allow_module_level=True)

from app.order_service.db import engine
from app.order_service.models import IdempotencyRecord, Order

ORDER_SERVICE_BASE_URL = os.getenv("ORDER_SERVICE_BASE_URL", "http://order-service:8005").rstrip("/")
ORDER_API_TOKEN = os.getenv("ORDER_API_TOKEN", "")


def _headers(tenant: str, key: str, operation_id: str) -> dict[str, str]:
    headers = {
        "Idempotency-Key": key,
        "X-Operation-Id": operation_id,
        "X-Tenant-Id": tenant,
    }
    if ORDER_API_TOKEN:
        headers["Authorization"] = f"Bearer {ORDER_API_TOKEN}"
    return headers


def _get_headers(tenant: str) -> dict[str, str]:
    headers = {"X-Tenant-Id": tenant}
    if ORDER_API_TOKEN:
        headers["Authorization"] = f"Bearer {ORDER_API_TOKEN}"
    return headers


def _payload() -> dict:
    return {
        "customer_id": "customer-contract-test",
        "currency": "usd",
        "items": [
            {"sku": "SKU-ONE", "quantity": 2, "unit_price_minor": 1250},
            {"sku": "SKU-TWO", "quantity": 1, "unit_price_minor": 800},
        ],
    }


@pytest.fixture
def order_scope():
    tenant = f"pytest-order-{uuid4()}"
    yield tenant
    # Each run owns a random tenant key; clean only those test rows.
    with Session(engine) as session, session.begin():
        session.execute(delete(IdempotencyRecord).where(IdempotencyRecord.tenant_id == tenant))
        session.execute(delete(Order).where(Order.tenant_id == tenant))


def _post(*, tenant: str, key: str, operation_id: str, payload: dict) -> httpx.Response:
    return httpx.post(
        f"{ORDER_SERVICE_BASE_URL}/orders",
        headers=_headers(tenant, key, operation_id),
        json=payload,
        timeout=20,
    )


def test_http_idempotency_parameter_binding_and_reconciliation(order_scope: str):
    tenant = order_scope
    key = f"idem-{uuid4()}"
    operation_id = str(uuid4())
    payload = _payload()

    first = _post(tenant=tenant, key=key, operation_id=operation_id, payload=payload)
    assert first.status_code == 201, first.text
    order = first.json()
    assert order["status"] == "CREATED"
    assert order["currency"] == "USD"
    assert order["total_minor"] == 3300
    assert first.headers["Idempotency-Replayed"] == "false"

    # Currency and whitespace are normalized before hashing. Replaying an
    # equivalent request returns the same committed order and response.
    replay_payload = _payload()
    replay_payload["currency"] = "USD"
    replay_payload["items"][0]["sku"] = " SKU-ONE "
    replay = _post(tenant=tenant, key=key, operation_id=operation_id, payload=replay_payload)
    assert replay.status_code == 200, replay.text
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json()["order_id"] == order["order_id"]

    changed = _payload()
    changed["items"][0]["quantity"] = 3
    conflict = _post(tenant=tenant, key=key, operation_id=operation_id, payload=changed)
    assert conflict.status_code == 409, conflict.text

    reused_operation = _post(
        tenant=tenant,
        key=f"different-key-{uuid4()}",
        operation_id=operation_id,
        payload=payload,
    )
    assert reused_operation.status_code == 409, reused_operation.text

    reconciled = httpx.get(
        f"{ORDER_SERVICE_BASE_URL}/operations/{key}",
        headers=_get_headers(tenant),
        timeout=10,
    )
    assert reconciled.status_code == 200, reconciled.text
    assert reconciled.json() == {"status": "SUCCEEDED", "result": order}

    fetched = httpx.get(
        f"{ORDER_SERVICE_BASE_URL}/orders/{order['order_id']}",
        headers=_get_headers(tenant),
        timeout=10,
    )
    assert fetched.status_code == 200, fetched.text
    assert fetched.json() == order

    hidden_from_other_tenant = httpx.get(
        f"{ORDER_SERVICE_BASE_URL}/orders/{order['order_id']}",
        headers=_get_headers(f"other-{uuid4()}"),
        timeout=10,
    )
    assert hidden_from_other_tenant.status_code == 404

    with Session(engine) as session:
        assert session.scalar(
            select(func.count()).select_from(Order).where(Order.tenant_id == tenant)
        ) == 1
        assert session.scalar(
            select(func.count()).select_from(IdempotencyRecord).where(IdempotencyRecord.tenant_id == tenant)
        ) == 1


def test_concurrent_same_key_and_payload_commit_exactly_one_order(order_scope: str):
    tenant = order_scope
    key = f"parallel-{uuid4()}"
    operation_id = str(uuid4())
    payload = _payload()

    def send_one(_: int) -> httpx.Response:
        return _post(tenant=tenant, key=key, operation_id=operation_id, payload=payload)

    with ThreadPoolExecutor(max_workers=12) as pool:
        responses = list(pool.map(send_one, range(12)))

    assert all(response.status_code in (200, 201) for response in responses), [
        (response.status_code, response.text) for response in responses
    ]
    order_ids = {response.json()["order_id"] for response in responses}
    assert len(order_ids) == 1
    assert sum(response.status_code == 201 for response in responses) == 1

    with Session(engine) as session:
        assert session.scalar(
            select(func.count()).select_from(Order).where(
                Order.tenant_id == tenant,
                Order.operation_id == operation_id,
            )
        ) == 1
        assert session.scalar(
            select(func.count()).select_from(IdempotencyRecord).where(
                IdempotencyRecord.tenant_id == tenant,
                IdempotencyRecord.idempotency_key == key,
            )
        ) == 1
