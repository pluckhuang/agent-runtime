"""Example read-only business API. Replace with real customer/order/payment adapters."""
from threading import Lock

from fastapi import FastAPI, Header, HTTPException

app = FastAPI(title="Example customer-service data API")
_results: dict[str, dict] = {}
_lock = Lock()


@app.get("/health")
def health():
    return {"status": "ok", "data": "example only"}


@app.post("/tools/{tool_name}")
def read_tool(tool_name: str, arguments: dict, idempotency_key: str = Header(alias="Idempotency-Key")):
    if tool_name == "get_customer":
        identifier = arguments.get("customer_id")
        result = {"customer_id": identifier, "name": "Example Customer", "tier": "standard"}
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
    # This sample only serves reads. Its process-local lookup is not an external
    # idempotency guarantee and must not be used to reconcile real writes.
    with _lock:
        _results[idempotency_key] = result
    return result


@app.get("/operations/{idempotency_key}")
def operation_result(idempotency_key: str):
    with _lock:
        result = _results.get(idempotency_key)
    if result is None:
        raise HTTPException(status_code=404, detail="Result unknown")
    return {"status": "SUCCEEDED", "result": result}
