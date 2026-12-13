"""Subprocess helpers for real order-runtime crash injection tests.

The parent test process kills this process with SIGKILL after it writes a marker.
The order HTTP request in ``after_remote_response`` is real; only the local
Runtime result commit is paused.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

from app.worker import Worker


def _wait_forever() -> None:
    while True:
        time.sleep(1)


def main() -> None:
    phase, operation_id, marker_path, lease_seconds = sys.argv[1:5]
    if phase == "process-once":
        worked = Worker(worker_id="order-runtime-restarted").process_once()
        print("worked" if worked else "idle", flush=True)
        return

    worker = Worker(worker_id=f"order-crash-{phase}", lease_seconds=int(lease_seconds))
    claim = worker.claim_operation(operation_id)
    if claim is None:
        raise RuntimeError(f"could not claim operation {operation_id}")

    if phase == "dispatched":
        if not worker._mark_dispatched(claim):
            raise RuntimeError("could not commit DISPATCHED barrier")
    elif phase == "after_remote_response":
        persist_result = worker._persist_result

        def stop_before_result_commit(*args, **kwargs):
            Path(marker_path).write_text(claim.attempt_id, encoding="utf-8")
            _wait_forever()
            return persist_result(*args, **kwargs)

        worker._persist_result = stop_before_result_commit
    elif phase != "claimed":
        raise ValueError(f"unknown crash phase: {phase}")

    if phase != "after_remote_response":
        Path(marker_path).write_text(claim.attempt_id, encoding="utf-8")
    if phase == "after_remote_response":
        worker._execute(claim)
    else:
        _wait_forever()


if __name__ == "__main__":
    main()
