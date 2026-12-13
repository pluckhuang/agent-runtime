"""SQLAlchemy database setup.

MySQL is the system of record.  The URL can be overridden for local development,
but the runtime itself does not provide a SQLite fallback.
"""

from __future__ import annotations

import os
from datetime import datetime
from typing import Callable, TypeVar

from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker


class Base(DeclarativeBase):
    pass


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "mysql+pymysql://runtime:runtime@mysql:3306/agent_runtime?charset=utf8mb4",
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=int(os.getenv("DB_POOL_RECYCLE_SECONDS", "1800")),
    pool_size=int(os.getenv("DB_POOL_SIZE", "10")),
    max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "20")),
)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)


def init_db() -> None:
    """Create MVP tables. Production schema changes should use migrations."""
    from app import models  # noqa: F401

    Base.metadata.create_all(engine)


Result = TypeVar("Result")


def server_now(session: Session) -> datetime:
    """Compare stored UTC deadlines against MySQL time, not a worker clock."""
    return session.scalar(select(func.utc_timestamp()))


def seconds_from_now(seconds: int):
    """SQL expression evaluated when the database writes the deadline."""
    return func.timestampadd(text("SECOND"), seconds, func.utc_timestamp())


def run_transaction(factory: sessionmaker, action: Callable[[Session], Result]) -> Result:
    with factory.begin() as session:
        return action(session)
