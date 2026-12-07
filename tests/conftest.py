"""
Test purpose:
    Provide shared fixtures for the Telecom Customer Churn tests.

When to create:
    When establishing the centralized pytest configuration.

When to run:
    Automatically when any test requests a fixture defined here.

Related application files:
    src/telecom_churn_app/core/database.py
    src/telecom_churn_app/repositories/
"""

import os

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine, make_url

from collections.abc import Iterator

from sqlalchemy.engine import Engine


@pytest.fixture(scope="session")
def test_engine() -> Iterator[Engine]:
    """
    Create a database engine for testing.

    Requires TELECOM_TEST_DATABASE_URL to point to a
    dedicated test database whose name ends with '_test'.
    """

    database_url = os.getenv("TELECOM_TEST_DATABASE_URL")

    if not database_url:
        pytest.fail(
            "TELECOM_TEST_DATABASE_URL is not configured. "
            "Set it to a dedicated PostgreSQL test database."
        )

    database_name = make_url(database_url).database

    if not database_name or not database_name.lower().endswith("_test"):
        pytest.fail(
            "Unsafe test database configuration. "
            "The database name must end with '_test'."
        )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    try:
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
    except Exception:
        engine.dispose()
        raise

    yield engine

    engine.dispose()
