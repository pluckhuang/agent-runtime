import os
from collections.abc import Iterator

import pytest
import redis
from sqlalchemy import Engine, create_engine


@pytest.fixture(scope="session")
def integration_services() -> Iterator[tuple[Engine, redis.Redis]]:
    """Open MySQL and Redis clients for Compose integration tests."""
    if os.getenv("RUN_INTEGRATION") != "1":
        pytest.skip("run the order-tests Compose service to use MySQL and Redis")

    database_url = os.getenv("DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")
    if not database_url or not redis_url:
        pytest.fail("DATABASE_URL and REDIS_URL are required for integration tests")

    engine = create_engine(database_url, pool_pre_ping=True)
    redis_client = redis.Redis.from_url(redis_url, decode_responses=True)
    try:
        yield engine, redis_client
    finally:
        redis_client.close()
        engine.dispose()
