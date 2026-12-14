"""One-shot process used to race independent Workers for a single Operation."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from tests.default_tools import claim_tool


def main() -> None:
    operation_id, ready_path, start_path, result_path, worker_id = sys.argv[1:6]
    Path(ready_path).write_text("ready", encoding="utf-8")
    start = Path(start_path)
    deadline = time.monotonic() + 30
    while not start.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("claim race did not receive its start signal")
        time.sleep(0.01)

    result = claim_tool("order.create", worker_id)
    if result is not None:
        assert result["operation_id"] == operation_id
    Path(result_path).write_text(json.dumps(result), encoding="utf-8")


if __name__ == "__main__":
    main()
