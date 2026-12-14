"""Durable Runtime records stored in MySQL/InnoDB."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db import Base


def utcnow() -> datetime:
    # MySQL DATETIME is stored as UTC-naive throughout this MVP.
    return datetime.now(UTC).replace(tzinfo=None)


def new_id() -> str:
    return str(uuid.uuid4())


class Task(Base):
    __tablename__ = "agent_tasks"
    __table_args__ = (
        UniqueConstraint("tenant_id", "request_key", name="uq_task_request_key"),
    )

    task_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False, default="default")
    request_key: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RUNNING")
    input_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    manifest_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    state_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    operation: Mapped["Operation"] = relationship(back_populates="task", cascade="all, delete-orphan")


class Operation(Base):
    __tablename__ = "tool_executions"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_operation_task"),
        UniqueConstraint("tenant_id", "idempotency_key", name="uq_operation_idempotency_key"),
        Index("ix_operation_claim", "status", "available_at", "lease_until"),
        Index("ix_operation_reconcile", "status", "updated_at"),
    )

    operation_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False, default="default")
    task_id: Mapped[str] = mapped_column(ForeignKey("agent_tasks.task_id", ondelete="CASCADE"), nullable=False)
    tool_name: Mapped[str] = mapped_column(String(128, collation="utf8mb4_0900_bin"), nullable=False)
    arguments_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    available_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    lease_owner: Mapped[str | None] = mapped_column(String(255), nullable=True)
    lease_until: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    current_attempt_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    dispatched_attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    dispatch_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    reconcile_after: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    reconcile_attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    state_version: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    task: Mapped[Task] = relationship(back_populates="operation")
    attempts: Mapped[list["Attempt"]] = relationship(back_populates="operation", cascade="all, delete-orphan")


class Attempt(Base):
    __tablename__ = "tool_execution_attempts"
    __table_args__ = (
        UniqueConstraint("operation_id", "attempt_no", name="uq_attempt_number"),
        Index("ix_attempt_operation", "operation_id", "created_at"),
    )

    attempt_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    operation_id: Mapped[str] = mapped_column(ForeignKey("tool_executions.operation_id", ondelete="CASCADE"), nullable=False)
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str] = mapped_column(String(255), nullable=False)
    operation_fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    task_fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="CLAIMED")
    request_started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    response_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    error_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)

    operation: Mapped[Operation] = relationship(back_populates="attempts")


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        UniqueConstraint("operation_id", "generation", name="uq_outbox_generation"),
        Index("ix_outbox_publish", "status", "available_at", "lease_until"),
    )

    event_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    operation_id: Mapped[str] = mapped_column(ForeignKey("tool_executions.operation_id", ondelete="CASCADE"), nullable=False)
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    available_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    lease_owner: Mapped[str | None] = mapped_column(String(255), nullable=True)
    lease_until: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    fencing_token: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    publish_attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class RuntimeToolContract(Base):
    """Immutable schema and version contract for a remotely executed tool."""

    __tablename__ = "runtime_tool_contracts"
    __table_args__ = (
        UniqueConstraint("tenant_id", "tool_name", "contract_version", name="uq_runtime_tool_contract_version"),
        Index("ix_runtime_tool_name", "tenant_id", "tool_name", "contract_version"),
    )

    contract_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    tenant_id: Mapped[str] = mapped_column(String(128), nullable=False, default="default")
    tool_name: Mapped[str] = mapped_column(String(128, collation="utf8mb4_0900_bin"), nullable=False)
    contract_version: Mapped[str] = mapped_column(String(64, collation="utf8mb4_0900_bin"), nullable=False)
    input_schema_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    output_schema_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class ToolRetryPolicy(Base):
    """Explicit opt-in per immutable tool contract. An absent row disables re-execution."""

    __tablename__ = "runtime_tool_retry_policies"

    contract_id: Mapped[str] = mapped_column(
        ForeignKey("runtime_tool_contracts.contract_id", ondelete="CASCADE"), primary_key=True
    )
    max_safe_retries: Mapped[int] = mapped_column(Integer, nullable=False)


class RuntimeOperationPolicy(Base):
    """Per-operation durable bounds for remote status reconciliation."""

    __tablename__ = "runtime_operation_policies"
    __table_args__ = (Index("ix_runtime_query_deadline", "query_deadline_at", "operation_id"),)

    operation_id: Mapped[str] = mapped_column(
        ForeignKey("tool_executions.operation_id", ondelete="CASCADE"), primary_key=True
    )
    query_deadline_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    deadline_source: Mapped[str] = mapped_column(String(64), nullable=False, default="submission")
    stopped_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
