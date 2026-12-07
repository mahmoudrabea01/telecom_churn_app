"""
Test purpose:
    Verify PostgreSQL connectivity and ensure tests use the isolated test database.

When to create:
    When establishing database connectivity tests.

When to run:
    - After changing database connection configuration.
    - After changing PostgreSQL Docker settings.
    - Before repository integration tests.

Related application files:
    src/telecom_churn_app/core/database.py
    src/telecom_churn_app/core/config.py
"""

from sqlalchemy import text
from sqlalchemy.engine import Engine


def test_database_connection(test_engine: Engine) -> None:
    with test_engine.connect() as connection:
        result = connection.execute(text("SELECT 1"))

    assert result.scalar_one() == 1


def test_database_name(test_engine: Engine) -> None:
    with test_engine.connect() as connection:
        database_name = connection.execute(
            text("SELECT current_database()")
        ).scalar_one()

    assert database_name.lower().endswith("_test")
