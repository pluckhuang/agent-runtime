"""One-shot process used to race independent Workers for a single Operation."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from app.worker import Worker


def main() -> None:
    operation_id, ready_path, start_path, result_path, worker_id = sys.argv[1:6]
    Path(ready_path).write_text("ready", encoding="utf-8")
    start = Path(start_path)
    deadline = time.monotonic() + 30
    while not start.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("claim race did not receive its start signal")
        time.sleep(0.01)

    claim = Worker(worker_id=worker_id).claim_operation(operation_id)
    result = None
    if claim is not None:
        result = {
            "operation_id": claim.operation_id,
            "worker_id": claim.worker_id,
            "attempt_id": claim.attempt_id,
            "operation_fencing_token": claim.operation_fencing_token,
        }
    Path(result_path).write_text(json.dumps(result), encoding="utf-8")


if __name__ == "__main__":
    main()
