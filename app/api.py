"""HTTP entry point for durable tool calls."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.db import init_db
from app.external_api import router as external_tool_router
from app.worker_api import router as external_worker_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Production Agent Runtime", version="0.2.0", lifespan=lifespan)
app.include_router(external_tool_router)
app.include_router(external_worker_router)


@app.get("/health")
def health():
    return {"status": "ok"}
