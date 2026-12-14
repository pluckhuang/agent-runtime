"""One-shot HTTP claimant process for testing distributed worker races."""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import httpx


def main() -> None:
    worker_id, ready_path, start_path, result_path = sys.argv[1:]
    api_url = os.getenv("ORDER_RUNTIME_API_URL", "http://test-api:8000")
    token = os.getenv("RUNTIME_WORKER_TOKEN", "")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    Path(ready_path).write_text("ready", encoding="utf-8")
    deadline = time.monotonic() + 20
    while not Path(start_path).exists() and time.monotonic() < deadline:
        time.sleep(0.005)
    if not Path(start_path).exists():
        raise TimeoutError("claim race did not start")

    response = httpx.post(
        f"{api_url}/v2/workers/claim",
        headers=headers,
        json={
            "worker_id": worker_id,
            "wait_seconds": 1,
            "tools": [{"name": "order.create_async", "version": "1"}],
        },
        timeout=20,
    )
    response.raise_for_status()
    Path(result_path).write_text(json.dumps(response.json()["work"]), encoding="utf-8")


if __name__ == "__main__":
    main()
