"""Stored tool contracts and the automatic query window for business workers."""
from __future__ import annotations

import os
from typing import Any

from jsonschema import Draft202012Validator
from referencing import Registry
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import RuntimeToolContract

QUERY_WINDOW_SECONDS = max(1, min(604800, int(os.getenv("RUNTIME_QUERY_WINDOW_SECONDS", "86400"))))


def lookup_tool_contract(
    session: Session,
    *,
    tenant_id: str,
    tool_name: str,
    version: str,
) -> RuntimeToolContract | None:
    return session.scalar(
        select(RuntimeToolContract).where(
            RuntimeToolContract.tenant_id == tenant_id,
            RuntimeToolContract.tool_name == tool_name,
            RuntimeToolContract.contract_version == version,
        )
    )


def validate_tool_input(contract: RuntimeToolContract, arguments: dict[str, Any]) -> dict[str, Any]:
    try:
        Draft202012Validator(contract.input_schema_json, registry=Registry()).validate(arguments)
    except Exception as exc:
        raise ValueError("Tool arguments do not match the registered input schema") from exc
    return arguments
