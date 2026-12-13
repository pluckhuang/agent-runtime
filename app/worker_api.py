"""Authenticated HTTP protocol for business-owned tool workers.

Workers register immutable schemas, pull work, acknowledge the dispatch barrier,
heartbeat their lease, then report a business result. Runtime stores all state;
worker code and business credentials stay in the business process.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, tuple_
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from app import remote_workers
from app.db import SessionLocal
from app.models import RuntimeToolContract
from app.recovery import recover_expired_work
from app.remote_workers import WorkerIdentity, WorkerResult
from app.tool_registry import TOOL_REGISTRY

router = APIRouter(prefix="/v1/workers", tags=["business tool workers"])

NAME_PATTERN = re.compile(r"^[a-zA-Z][a-zA-Z0-9_.-]{0,127}$")
VERSION_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,63}$")
CLAIM_CANDIDATE_LIMIT = 200


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _require_worker_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.getenv("RUNTIME_WORKER_TOKEN", "")
    if not expected:
        return
    supplied = authorization or ""
    prefix = "Bearer "
    if not supplied.startswith(prefix) or not hmac.compare_digest(supplied[len(prefix) :], expected):
        raise HTTPException(status_code=401, detail="Unauthorized worker")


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


@router.post("/register", dependencies=[Depends(_require_worker_token)])
def register_worker(request: RegisterWorkerRequest):
    clean_tools = []
    seen: set[tuple[str, str]] = set()
    for item in request.tools:
        if not NAME_PATTERN.fullmatch(item.name) or not VERSION_PATTERN.fullmatch(item.version):
            raise HTTPException(status_code=422, detail="Invalid tool name or version")
        key = (item.name, item.version)
        if key in seen:
            raise HTTPException(status_code=422, detail="Duplicate tool version in registration")
        seen.add(key)
        if item.name in TOOL_REGISTRY:
            raise HTTPException(
                status_code=409, detail=f"Tool name {item.name} is reserved by the Runtime built-in registry"
            )
        input_schema = _check_schema(item.input_schema)
        output_schema = _check_schema(item.output_schema)
        clean_tools.append((item.name, item.version, input_schema, output_schema))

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


@router.post("/claim", dependencies=[Depends(_require_worker_token)])
def claim_work(request: ClaimWorkerRequest):
    requested = {(item.name, item.version) for item in request.tools}
    if not requested:
        raise HTTPException(status_code=422, detail="Worker must list the tool versions it can execute")
    with SessionLocal.begin() as session:
        recover_expired_work(session)
        capabilities = _candidate_tools(session, requested)
        work = _claim_one(session, request.worker_id, capabilities)
    return {"work": work}


@router.post("/dispatched", dependencies=[Depends(_require_worker_token)])
def mark_dispatched(identity: WorkerIdentity):
    with SessionLocal.begin() as session:
        allowed = remote_workers.mark_dispatched(session, identity)
    if not allowed:
        raise HTTPException(status_code=409, detail="Worker lease was lost before dispatch")
    return {"ok": True}


@router.post("/heartbeat", dependencies=[Depends(_require_worker_token)])
def heartbeat(identity: WorkerIdentity):
    with SessionLocal.begin() as session:
        renewed = remote_workers.renew(session, identity)
    if not renewed:
        raise HTTPException(status_code=409, detail="Worker lease was lost")
    return {"ok": True}


@router.post("/result", dependencies=[Depends(_require_worker_token)])
def complete_work(result: WorkerResult):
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
