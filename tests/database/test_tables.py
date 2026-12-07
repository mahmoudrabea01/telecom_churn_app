"""
Test purpose:
    Verify that all required application tables exist.

When to create:
    When establishing database table validation tests.

When to run:
    - After modifying infra/create_schema.sql.
    - After changing database table definitions.
    - Before repository integration tests.

Related application files:
    infra/create_schema.sql
    src/telecom_churn_app/repositories/
"""

from sqlalchemy import text
from sqlalchemy.engine import Engine

REQUIRED_TABLES = {
    ("raw", "customers"),
    ("raw", "daily_activity"),
    ("raw", "live_events"),
    ("serving", "predictions"),
}


def test_required_tables_exist(test_engine: Engine) -> None:
    query = text("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema IN ('raw', 'serving')
          AND table_type = 'BASE TABLE'
    """)

    with test_engine.connect() as connection:
        rows = connection.execute(query).all()

    existing_tables = {(row.table_schema, row.table_name) for row in rows}

    missing_tables = REQUIRED_TABLES - existing_tables

    assert not missing_tables, f"Missing database tables: {sorted(missing_tables)}"
