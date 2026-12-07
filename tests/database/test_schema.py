"""
Test purpose:
    Verify that the required PostgreSQL schemas exist.

When to create:
    When establishing database schema validation tests.

When to run:
    - After modifying infra/create_schema.sql.
    - After changing database initialization scripts.
    - Before repository integration tests.

Related application files:
    infra/create_schema.sql
    src/telecom_churn_app/core/database.py
"""

from sqlalchemy import text
from sqlalchemy.engine import Engine

REQUIRED_SCHEMAS = {"raw", "analytics", "serving"}


def test_required_schemas_exist(test_engine: Engine) -> None:
    query = text("""
        SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name IN ('raw', 'analytics', 'serving')
    """)

    with test_engine.connect() as connection:
        existing_schemas = set(connection.execute(query).scalars())

    missing_schemas = REQUIRED_SCHEMAS - existing_schemas

    assert not missing_schemas, f"Missing database schemas: {sorted(missing_schemas)}"
