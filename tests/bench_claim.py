"""Local load generator. Run only in an isolated Compose test project."""

import asyncio
import json
import math
import os
import time
import uuid
from collections import Counter

import httpx
import uvicorn
from sqlalchemy import event

from app.api import app
from app.db import engine

workers = int(os.getenv("CLIENTS", "100"))
wait = int(os.getenv("RUNTIME_LONG_POLL_SECONDS", "15"))
duration = int(os.getenv("SECONDS_IDLE", "20"))
jobs = int(os.getenv("JOBS", "30"))
if not 1 <= wait <= 30 or min(workers, duration, jobs) < 1:
    raise ValueError("Use a 1–30 second claim wait and positive CLIENTS, SECONDS_IDLE and JOBS")
counts = Counter()


@event.listens_for(engine, "before_cursor_execute")
def count_sql(conn, cursor, statement, parameters, context, executemany):
    counts["sql"] += 1


async def run():
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=18991, log_level="error", timeout_graceful_shutdown=3)
    )
    serving = asyncio.create_task(server.serve())
    while not server.started:
        if serving.done():
            await serving
        await asyncio.sleep(0.05)
    label = "bench." + uuid.uuid4().hex
    tool = {"name": label, "version": "1"}
    started = {}
    latencies = []
    headers = {"Authorization": "Bearer " + os.environ["RUNTIME_WORKER_TOKEN"]}
    limits = httpx.Limits(max_connections=workers + 10, max_keepalive_connections=workers + 10)
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:18991", headers=headers, limits=limits, timeout=wait + 30, trust_env=False
    ) as client:

        async def post(path, data, **kwargs):
            response = await client.post(path, json=data, **kwargs)
            response.raise_for_status()
            return response.json()

        await post(
            "/v2/workers/register",
            {
                "worker_id": label,
                "tools": [{**tool, "input_schema": {"type": "object"}}],
            },
        )

        async def poll(index):
            identity = {"worker_id": f"{label}-{index}"}
            request = {**identity, "tools": [tool], "wait_seconds": wait}
            while True:
                counts["requests"] += 1
                item = (await post("/v2/workers/claim", request))["work"]
                if not item:
                    continue
                slot = item["arguments"]["slot"]
                latency = time.monotonic() - started[slot]
                for key in ("operation_id", "attempt_id", "operation_fencing_token", "task_fencing_token"):
                    identity[key] = item[key]
                await post("/v2/workers/dispatched", identity)
                await post("/v2/workers/result", {**identity, "state": "SUCCEEDED", "result": {}})
                latencies.append(latency)

        async def submit(slot):
            started[slot] = time.monotonic()
            await post(
                "/v2/tool-calls",
                {"tool": label, "version": "1", "arguments": {"slot": slot}},
                headers={"Idempotency-Key": f"{label}-{slot}"},
            )

        counts.clear()
        clients = [asyncio.create_task(poll(i)) for i in range(workers)]
        try:
            await asyncio.sleep(duration)
            idle = counts.copy()
            for i in range(jobs):
                await submit(i)
                await asyncio.sleep(0.08)
            async with asyncio.timeout(45):
                while len(latencies) < jobs:
                    for task in clients:
                        if task.done():
                            task.result()
                    await asyncio.sleep(0.05)
            print(
                json.dumps(
                    dict(
                        workers=workers,
                        wait=wait,
                        seconds=duration,
                        idle=idle,
                        completed=len(latencies),
                        latencies_ms=[round(v * 1000, 2) for v in latencies],
                        p95_ms=round(sorted(latencies)[math.ceil(jobs * 0.95) - 1] * 1000, 2),
                    )
                )
            )
        finally:
            for task in clients:
                task.cancel()
            await asyncio.gather(*clients, return_exceptions=True)
            server.should_exit = True
            await serving


if __name__ == "__main__":
    asyncio.run(run())
