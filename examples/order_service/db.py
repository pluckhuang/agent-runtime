"""Database ownership for the independent order service."""

from __future__ import annotations

import os
from collections.abc import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker


class Base(DeclarativeBase):
    pass


DATABASE_URL = os.getenv(
    "ORDER_DATABASE_URL",
    "mysql+pymysql://orders:orders@order-mysql:3306/orders?charset=utf8mb4",
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=int(os.getenv("ORDER_DB_POOL_RECYCLE_SECONDS", "1800")),
    pool_size=int(os.getenv("ORDER_DB_POOL_SIZE", "10")),
    max_overflow=int(os.getenv("ORDER_DB_MAX_OVERFLOW", "20")),
)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)


def init_db() -> None:
    from examples.order_service import models  # noqa: F401

    Base.metadata.create_all(engine)


def get_session() -> Generator[Session, None, None]:
    with SessionLocal() as session:
        yield session
