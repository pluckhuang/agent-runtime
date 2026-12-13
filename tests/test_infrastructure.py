import pytest
from sqlalchemy import text


@pytest.mark.integration
def test_mysql_8_and_redis_are_ready(integration_services):
    engine, redis_client = integration_services

    with engine.connect() as connection:
        version = connection.execute(text("SELECT VERSION()")).scalar_one()

    assert version.startswith("8.")
    assert redis_client.ping() is True
