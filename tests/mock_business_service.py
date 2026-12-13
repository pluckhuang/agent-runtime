"""Deterministic HTTP business endpoint for integration and recovery tests.

The `drop_after_record` mode stores the external result but returns 502. This
models an uncertain response so the worker must reconcile, not send a duplicate.
"""

from __future__ import annotations

import threading
import time
from typing import Literal

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Deterministic business API test service")
_lock = threading.Lock()
_mode: Literal["success", "drop_after_record", "drop_without_record"] = "success"
_delay_seconds = 0.0
_dispatch_count = 0
_reconcile_count = 0
_by_tool: dict[str, int] = {}
_results: dict[str, dict] = {}
_active_requests = 0
_max_concurrent_requests = 0


class TestConfig(BaseModel):
    mode: Literal["success", "drop_after_record", "drop_without_record"] = "success"
    reset: bool = False
    delay_seconds: float = 0.0


@app.get("/health")
def health():
    return {"status": "ok", "mode": "deterministic-test-double"}


@app.post("/test-support/config")
def configure(config: TestConfig):
    global _mode, _delay_seconds, _dispatch_count, _reconcile_count, _by_tool, _results
    global _active_requests, _max_concurrent_requests
    with _lock:
        _mode = config.mode
        _delay_seconds = config.delay_seconds
        if config.reset:
            _dispatch_count = 0
            _reconcile_count = 0
            _by_tool = {}
            _results = {}
            _active_requests = 0
            _max_concurrent_requests = 0
    return {"mode": _mode}


@app.get("/test-support/stats")
def stats():
    with _lock:
        return {
            "mode": _mode,
            "dispatch_count": _dispatch_count,
            "reconcile_count": _reconcile_count,
            "by_tool": dict(_by_tool),
            "active_requests": _active_requests,
            "max_concurrent_requests": _max_concurrent_requests,
        }


@app.post("/tools/{tool_name}")
def read_tool(
    tool_name: str,
    arguments: dict,
    idempotency_key: str = Header(alias="Idempotency-Key"),
):
    global _dispatch_count, _active_requests, _max_concurrent_requests
    if tool_name == "get_customer":
        identifier = arguments.get("customer_id")
        result = {"customer_id": identifier, "name": "Test Customer", "tier": "standard"}
    elif tool_name == "get_order":
        identifier = arguments.get("order_id")
        result = {"order_id": identifier, "status": "processing", "currency": "USD"}
    elif tool_name == "get_payment":
        identifier = arguments.get("order_id")
        result = {"order_id": identifier, "status": "paid", "currency": "USD"}
    else:
        raise HTTPException(status_code=404, detail="Unknown tool")
    if not isinstance(identifier, str) or not identifier.strip():
        raise HTTPException(status_code=422, detail="Missing customer_id or order_id")

    with _lock:
        _dispatch_count += 1
        _by_tool[tool_name] = _by_tool.get(tool_name, 0) + 1
        mode = _mode
        delay_seconds = _delay_seconds
        _active_requests += 1
        _max_concurrent_requests = max(_max_concurrent_requests, _active_requests)

    try:
        if delay_seconds > 0:
            time.sleep(delay_seconds)
    finally:
        with _lock:
            _active_requests -= 1

    with _lock:
        if mode != "drop_without_record":
            _results[idempotency_key] = result

    if mode in {"drop_after_record", "drop_without_record"}:
        raise HTTPException(status_code=502, detail="synthetic response loss after dispatch")
    return result


@app.get("/operations/{idempotency_key}")
def operation_result(idempotency_key: str):
    global _reconcile_count
    with _lock:
        _reconcile_count += 1
        result = _results.get(idempotency_key)
    if result is None:
        raise HTTPException(status_code=404, detail="Result not found")
    return {"status": "SUCCEEDED", "result": result}
