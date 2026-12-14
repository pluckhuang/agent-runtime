"""API-local waiters, Redis cross-process hints, and MySQL recovery."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager

import redis
import redis.asyncio as async_redis
from sqlalchemy import func

from app.db import SessionLocal
from app.outbox import CHANNEL, publish_one
from app.recovery import recover_expired_work
from app.remote_workers import due_work

logger = logging.getLogger(__name__)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
Capability = tuple[str, str]


class Waiters:
    """One process, one event loop. Register before reading to avoid lost wakeups."""

    def __init__(self):
        self.pending: dict[asyncio.Event, set[Capability]] = {}
        self.probes: dict[frozenset[Capability], asyncio.Future[bool]] = {}
        self.shared_empty = 0
        self.requests = 0
        self.empty = 0
        self.claims = {"execute": 0, "query": 0}
        self.notifications = 0
        self.redis_connected = False

    def metrics(self) -> str:
        # Mutated and read on the same API event loop. No per-operation labels.
        counters = {
            "runtime_claim_requests_total": self.requests,
            "runtime_shared_empty_total": self.shared_empty,
            "runtime_empty_claims_total": self.empty,
            "runtime_execute_claims_total": self.claims["execute"],
            "runtime_query_claims_total": self.claims["query"],
            "runtime_redis_notifications_total": self.notifications,
        }
        gauges = {
            "runtime_waiting_workers": len(self.pending),
            "runtime_redis_connected": int(self.redis_connected),
        }
        lines = []
        for kind, values in (("counter", counters), ("gauge", gauges)):
            for key, value in values.items():
                lines.append(f"# TYPE {key} {kind}")
                lines.append(f"{key} {value}")
        return "\n".join(lines) + "\n"

    def subscribe(self, tools: set[Capability]) -> asyncio.Event:
        event = asyncio.Event()
        self.pending[event] = tools
        return event

    def notify(self, tool: Capability) -> None:
        for event, tools in self.pending.items():
            if not event.is_set() and tool in tools:
                event.set()
                return


def scan(tools: set[Capability]) -> list[Capability]:
    """One bounded periodic pass per API, independent of the number of requests."""
    with SessionLocal.begin() as session:
        counts = recover_expired_work(session)
    if any(counts.values()):
        logger.info("Recovered operations %s", counts)
    if not tools:
        return []
    with SessionLocal() as session:
        due = due_work(tools, func.utc_timestamp())
        statement = due.with_only_columns(due.selected_columns.tool_name, due.selected_columns.version)
        return [(name, version) for name, version in session.execute(statement.limit(300))]


async def recover(waiters: Waiters):
    while True:
        try:
            tools = set().union(*waiters.pending.values())
            for key in await asyncio.to_thread(scan, tools):
                waiters.notify(key)
        except Exception:
            logger.exception("Periodic recovery failed")
        await asyncio.sleep(1)


async def publish(ready: asyncio.Event):
    owner = f"publisher-{uuid.uuid4()}"
    client = redis.Redis.from_url(REDIS_URL, socket_timeout=1, socket_connect_timeout=1)
    try:
        while True:
            try:
                ready.clear()
                sent = await asyncio.to_thread(publish_one, SessionLocal, client, owner, 15)
                if not sent:
                    try:
                        await asyncio.wait_for(ready.wait(), 1)
                    except TimeoutError:
                        pass
            except Exception:
                logger.exception("Outbox publisher failed")
                await asyncio.sleep(1)
    finally:
        client.close()


async def listen(waiters: Waiters):
    # Pub/Sub broadcasts across API replicas. Each wakes at most one local
    # waiter per hint. SQL row locks decide which replica wins.
    async with async_redis.from_url(REDIS_URL, socket_connect_timeout=1) as client:
        while True:
            try:
                async with client.pubsub() as channel:
                    await channel.subscribe(CHANNEL)
                    waiters.redis_connected = True
                    async for message in channel.listen():
                        if message["type"] == "message":
                            waiters.notifications += 1
                            hint = json.loads(message["data"])
                            waiters.notify((hint["tool"], hint["version"]))
            except Exception as exc:
                waiters.redis_connected = False
                logger.warning("Notification channel unavailable: %s", type(exc).__name__)
                await asyncio.sleep(2)


@asynccontextmanager
async def scheduling(app):
    waiters = app.state.waiters = Waiters()
    ready = app.state.outbox_ready = asyncio.Event()
    tasks = []
    # Protocol tests can own time and the Outbox explicitly.
    if os.getenv("RUNTIME_BACKGROUND", "1") == "1":
        tasks = [asyncio.create_task(coro) for coro in (recover(waiters), publish(ready), listen(waiters))]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
