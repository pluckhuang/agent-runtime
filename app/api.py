"""HTTP entry point for durable tool calls."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import PlainTextResponse

from app import __version__
from app.db import init_db
from app.external_api import router as external_tool_router
from app.scheduling import scheduling
from app.worker_api import router as external_worker_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    async with scheduling(app):
        yield


app = FastAPI(title="Agent Runtime", version=__version__, lifespan=lifespan)
app.include_router(external_tool_router)
app.include_router(external_worker_router)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics():
    return app.state.waiters.metrics()
