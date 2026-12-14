"""HTTP protocol shared by gateway and business tool workers.

Workers register immutable schemas, pull work, acknowledge the dispatch barrier,
heartbeat their lease, then report a business result. Runtime stores all state;
worker code and business credentials stay in the business process.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import os
import re
import uuid
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, tuple_
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app import remote_workers
from app.db import SessionLocal
from app.models import RuntimeToolContract
from app.remote_workers import WorkerIdentity, WorkerResult
from app.scheduling import Waiters
from app.tool_registry import TOOL_REGISTRY

router = APIRouter(prefix="/v1/workers", tags=["tool workers"])

NAME_PATTERN = re.compile(r"^[a-zA-Z][a-zA-Z0-9_.-]{0,127}$")
VERSION_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,63}$")
CLAIM_CANDIDATE_LIMIT = 200


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _authorize(worker_id: str, authorization: str | None) -> bool:
    # A separate role owns the static gateway contracts. Scope every callback,
    # including heartbeat/result, to the same worker id namespace as the claim.
    builtin = worker_id.startswith("builtin:")
    expected = os.getenv("RUNTIME_BUILTIN_TOKEN" if builtin else "RUNTIME_WORKER_TOKEN", "")
    if builtin and not expected:
        raise HTTPException(status_code=403, detail="Built-in worker disabled")
    if expected and not hmac.compare_digest((authorization or "").encode(), f"Bearer {expected}".encode()):
        raise HTTPException(status_code=401, detail="Unauthorized worker")
    return builtin


class ToolContractInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str = Field(min_length=1, max_length=128)
    version: str = Field(min_length=1, max_length=64)
    input_schema: dict[str, Any]
    output_schema: dict[str, Any] | None = None


class RegisterWorkerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    worker_id: str = Field(min_length=1, max_length=255)
    tools: list[ToolContractInput] = Field(min_length=1, max_length=100)


class WorkerCapability(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str = Field(min_length=1, max_length=128)
    version: str = Field(min_length=1, max_length=64)


class ClaimWorkerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    worker_id: str = Field(min_length=1, max_length=255)
    wait_seconds: int = Field(default=0, ge=0, le=30)
    tools: list[WorkerCapability] = Field(default_factory=list, max_length=100)


def _check_schema(schema: dict[str, Any] | None) -> dict[str, Any] | None:
    if schema is None:
        return None
    if len(_canonical(schema).encode("utf-8")) > 65536:
        raise HTTPException(status_code=422, detail="Tool schema exceeds 64 KiB")

    def reject_remote_refs(value: Any) -> None:
        if isinstance(value, dict):
            for keyword in ("$ref", "$dynamicRef", "$recursiveRef"):
                ref = value.get(keyword)
                if ref is not None and (not isinstance(ref, str) or not ref.startswith("#/")):
                    raise HTTPException(
                        status_code=422, detail="Tool schemas may only use local JSON Pointer refs"
                    )
            for nested in value.values():
                reject_remote_refs(nested)
        elif isinstance(value, list):
            for nested in value:
                reject_remote_refs(nested)

    reject_remote_refs(schema)
    try:
        Draft202012Validator.check_schema(schema)
    except Exception as exc:
        raise HTTPException(status_code=422, detail="Invalid JSON Schema") from exc
    if schema.get("type") not in (None, "object"):
        raise HTTPException(status_code=422, detail="Tool input and output schemas must describe an object")
    return schema


@router.post("/register")
def register_worker(request: RegisterWorkerRequest, authorization: str | None = Header(None)):
    builtin = _authorize(request.worker_id, authorization)
    clean_tools = []
    seen: set[tuple[str, str]] = set()
    for item in request.tools:
        if not NAME_PATTERN.fullmatch(item.name) or not VERSION_PATTERN.fullmatch(item.version):
            raise HTTPException(status_code=422, detail="Invalid tool name or version")
        key = (item.name, item.version)
        if key in seen:
            raise HTTPException(status_code=422, detail="Duplicate tool version in registration")
        seen.add(key)
        if builtin:
            definition = TOOL_REGISTRY.get(item.name)
            if (
                definition is None
                or item.version != definition.contract_version
                or item.input_schema != definition.input_model.model_json_schema()
            ):
                raise HTTPException(status_code=409, detail="Unexpected built-in tool contract")
            continue
        if item.name in TOOL_REGISTRY:
            raise HTTPException(
                status_code=409, detail=f"Tool name {item.name} is reserved by the Runtime built-in registry"
            )
        input_schema = _check_schema(item.input_schema)
        output_schema = _check_schema(item.output_schema)
        clean_tools.append((item.name, item.version, input_schema, output_schema))

    if builtin:
        return {
            "worker_id": request.worker_id,
            "registered": [{"name": name, "version": version} for name, version in sorted(seen)],
        }
    registered = []
    with SessionLocal.begin() as session:
        for name, version, input_schema, output_schema in clean_tools:
            insert = mysql_insert(RuntimeToolContract).values(
                contract_id=str(uuid.uuid4()),
                tenant_id="default",
                tool_name=name,
                contract_version=version,
                input_schema_json=input_schema,
                output_schema_json=output_schema,
            )
            session.execute(insert.on_duplicate_key_update(contract_id=RuntimeToolContract.contract_id))
            existing = session.scalar(
                select(RuntimeToolContract)
                .where(
                    RuntimeToolContract.tenant_id == "default",
                    RuntimeToolContract.tool_name == name,
                    RuntimeToolContract.contract_version == version,
                )
                .with_for_update()
            )
            if existing is None:
                raise RuntimeError("tool contract upsert did not create a row")
            same = _canonical(existing.input_schema_json) == _canonical(input_schema) and _canonical(
                existing.output_schema_json
            ) == _canonical(output_schema)
            if not same:
                raise HTTPException(status_code=409, detail=f"Tool contract {name}@{version} is immutable")
            registered.append({"name": name, "version": version})
    return {"worker_id": request.worker_id, "registered": registered}


def _candidate_tools(session: Session, requested: set[tuple[str, str]]) -> set[tuple[str, str]]:
    owned = session.execute(
        select(RuntimeToolContract.tool_name, RuntimeToolContract.contract_version).where(
            RuntimeToolContract.tenant_id == "default",
            tuple_(RuntimeToolContract.tool_name, RuntimeToolContract.contract_version).in_(requested),
        )
    ).all()
    owned_set = {(name, version) for name, version in owned}
    return owned_set & requested


def _claim_one(session: Session, worker_id: str, capabilities: set[tuple[str, str]]) -> dict[str, Any] | None:
    return remote_workers.claim_one(session, worker_id, capabilities, limit=CLAIM_CANDIDATE_LIMIT)


def _try_claim(worker_id: str, requested: set[tuple[str, str]], builtin: bool) -> dict[str, Any] | None:
    # No transaction or database connection survives an async wait.
    with SessionLocal.begin() as session:
        capabilities = requested if builtin else _candidate_tools(session, requested)
        return _claim_one(session, worker_id, capabilities)


@router.post("/claim")
async def claim_work(request: ClaimWorkerRequest, http: Request, authorization: str | None = Header(None)):
    builtin = _authorize(request.worker_id, authorization)
    requested = {(item.name, item.version) for item in request.tools}
    if not requested:
        raise HTTPException(status_code=422, detail="Worker must list the tool versions it can execute")
    for name, version in requested:
        definition = TOOL_REGISTRY.get(name)
        if builtin != bool(definition) or (builtin and version != definition.contract_version):
            raise HTTPException(status_code=403, detail="Worker cannot claim this tool")

    waiters: Waiters = http.app.state.waiters
    waiters.requests += 1
    work = await _wait_for_work(request, http, waiters, requested, builtin)
    if work is None:
        waiters.empty += 1
    else:
        waiters.claims[work["phase"]] += 1
    return {"work": work}


async def _probe(
    worker_id: str,
    requested: set[tuple[str, str]],
    builtin: bool,
    waiters: Waiters,
) -> dict[str, Any] | None:
    """Share only a simultaneous miss. A lease is never transferred to a follower."""
    key = frozenset(requested)
    active = waiters.probes.get(key)
    if active is not None:
        if await asyncio.shield(active):
            waiters.shared_empty += 1
            return None
        # There may be a backlog. Allow parallel claims under independent row locks.
        return await asyncio.to_thread(_try_claim, worker_id, requested, builtin)

    active = waiters.probes[key] = asyncio.get_running_loop().create_future()
    empty = False
    try:
        work = await asyncio.to_thread(_try_claim, worker_id, requested, builtin)
        empty = work is None
        return work
    finally:
        waiters.probes.pop(key)
        active.set_result(empty)


async def _wait_for_work(
    request: ClaimWorkerRequest,
    http: Request,
    waiters: Waiters,
    requested: set[tuple[str, str]],
    builtin: bool,
) -> dict[str, Any] | None:
    if request.wait_seconds == 0:
        return await asyncio.to_thread(_try_claim, request.worker_id, requested, builtin)

    loop = asyncio.get_running_loop()
    deadline = loop.time() + request.wait_seconds
    event = waiters.subscribe(requested)
    try:
        while True:
            event.clear()
            if await http.is_disconnected():
                return None
            work = await _probe(request.worker_id, requested, builtin, waiters)
            if work or loop.time() >= deadline:
                return work
            # Check for closed sockets without polling MySQL. A stale hint
            # only causes another claim attempt within the original deadline.
            while not event.is_set() and loop.time() < deadline:
                try:
                    await asyncio.wait_for(event.wait(), min(1, deadline - loop.time()))
                except TimeoutError:
                    if await http.is_disconnected():
                        return None
    finally:
        waiters.pending.pop(event, None)


@router.post("/dispatched")
def mark_dispatched(identity: WorkerIdentity, authorization: str | None = Header(None)):
    _authorize(identity.worker_id, authorization)
    with SessionLocal.begin() as session:
        allowed = remote_workers.mark_dispatched(session, identity)
    if not allowed:
        raise HTTPException(status_code=409, detail="Worker lease was lost before dispatch")
    return {"ok": True}


@router.post("/heartbeat")
def heartbeat(identity: WorkerIdentity, authorization: str | None = Header(None)):
    _authorize(identity.worker_id, authorization)
    with SessionLocal.begin() as session:
        renewed = remote_workers.renew(session, identity)
    if not renewed:
        raise HTTPException(status_code=409, detail="Worker lease was lost")
    return {"ok": True}


@router.post("/result")
def complete_work(result: WorkerResult, authorization: str | None = Header(None)):
    _authorize(result.worker_id, authorization)
    try:
        with SessionLocal.begin() as session:
            status = remote_workers.complete_work(session, result)
    except remote_workers.ContractConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except remote_workers.InvalidToolResult as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if status is None:
        raise HTTPException(status_code=409, detail="Worker lease or fencing token is stale")
    return {"status": status}
