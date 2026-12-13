"""Claim an Operation, optionally cross DISPATCHED, then wait to be killed."""

from __future__ import annotations

import sys
import time
from pathlib import Path

from app.worker import Worker


def main() -> None:
    phase, operation_id, marker_path, lease_seconds = sys.argv[1:5]
    worker = Worker(worker_id=f"crash-test-{phase}", lease_seconds=int(lease_seconds))
    claim = worker.claim_operation(operation_id)
    if claim is None:
        raise RuntimeError(f"could not claim operation {operation_id}")
    if phase == "dispatched" and not worker._mark_dispatched(claim):
        raise RuntimeError("could not commit DISPATCHED barrier")
    Path(marker_path).write_text(claim.attempt_id, encoding="utf-8")
    while True:
        time.sleep(1)


if __name__ == "__main__":
    main()
