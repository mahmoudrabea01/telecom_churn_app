"""
Test purpose:
    Provide isolated PostgreSQL fixtures for repository integration tests.

When to create:
    When multiple repository tests need shared database setup and cleanup.

When to run:
    Automatically when running tests under tests/repos/.

Related application files:
    src/telecom_churn_app/repositories/prediction_repository.py
    src/telecom_churn_app/repositories/feature_repository.py
    infra/create_schema.sql
"""

from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine


@pytest.fixture
def prediction_customer_ids(test_engine: Engine) -> Iterator[tuple[int, int]]:
    """Create two customers for prediction repository tests."""

    customer_ids = (999991, 999992)

    with test_engine.begin() as connection:
        for customer_id in customer_ids:
            connection.execute(
                text("""
                    DELETE FROM serving.predictions
                    WHERE customer_id = :customer_id
                """),
                {"customer_id": customer_id},
            )

            connection.execute(
                text("""
                    DELETE FROM raw.customers
                    WHERE customer_id = :customer_id
                """),
                {"customer_id": customer_id},
            )

        connection.execute(
            text("""
                INSERT INTO raw.customers (
                    customer_id,
                    age,
                    region,
                    plan_type,
                    contract_type,
                    tenure_months,
                    monthly_fee,
                    autopay,
                    churned
                )
                VALUES (
                    :customer_id,
                    30,
                    'Cairo',
                    'Plus',
                    'Monthly',
                    24,
                    250,
                    1,
                    0
                )
            """),
            [{"customer_id": customer_id} for customer_id in customer_ids],
        )

    yield customer_ids

    with test_engine.begin() as connection:
        for customer_id in customer_ids:
            connection.execute(
                text("""
                    DELETE FROM serving.predictions
                    WHERE customer_id = :customer_id
                """),
                {"customer_id": customer_id},
            )

            connection.execute(
                text("""
                    DELETE FROM raw.customers
                    WHERE customer_id = :customer_id
                """),
                {"customer_id": customer_id},
            )


@pytest.fixture
def feature_customer_id(test_engine: Engine) -> Iterator[int]:
    """Create a customer with historical and live activity for feature tests."""

    customer_id = 999993

    with test_engine.begin() as connection:
        connection.execute(
            text("""
                DELETE FROM raw.live_events
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )

        connection.execute(
            text("""
                DELETE FROM raw.daily_activity
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )

        connection.execute(
            text("""
                DELETE FROM raw.customers
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )

        connection.execute(text("""
                DROP VIEW IF EXISTS analytics.ml_customer_churn_dataset
                CASCADE
            """))

        connection.execute(text("""
                DROP TABLE IF EXISTS analytics.ml_customer_churn_dataset
                CASCADE
            """))

        connection.execute(
            text("""
                INSERT INTO raw.customers (
                    customer_id,
                    age,
                    region,
                    plan_type,
                    contract_type,
                    tenure_months,
                    monthly_fee,
                    autopay,
                    churned
                )
                VALUES (
                    :customer_id,
                    30,
                    'Cairo',
                    'Plus',
                    'Monthly',
                    24,
                    250,
                    1,
                    0
                )
            """),
            {"customer_id": customer_id},
        )

        # Create a minimal test version of the dbt model.
        connection.execute(text("""
                CREATE TABLE analytics.ml_customer_churn_dataset (
                    customer_id BIGINT PRIMARY KEY,
                    age INTEGER,
                    region TEXT,
                    plan_type TEXT,
                    contract_type TEXT,
                    tenure_months INTEGER,
                    monthly_fee NUMERIC,
                    autopay SMALLINT,
                    total_usage_minutes NUMERIC,
                    total_data_gb NUMERIC,
                    total_support_calls NUMERIC,
                    total_late_payments NUMERIC
                )
            """))

        connection.execute(
            text("""
                INSERT INTO analytics.ml_customer_churn_dataset (
                    customer_id,
                    age,
                    region,
                    plan_type,
                    contract_type,
                    tenure_months,
                    monthly_fee,
                    autopay,
                    total_usage_minutes,
                    total_data_gb,
                    total_support_calls,
                    total_late_payments
                )
                VALUES (
                    :customer_id,
                    30,
                    'Cairo',
                    'Plus',
                    'Monthly',
                    24,
                    250,
                    1,
                    900,
                    18,
                    1,
                    0
                )
            """),
            {"customer_id": customer_id},
        )

        # Two historical activity records.
        connection.execute(
            text("""
                INSERT INTO raw.daily_activity (
                    event_id,
                    customer_id,
                    activity_date,
                    usage_minutes,
                    data_gb,
                    support_call,
                    late_payment
                )
                VALUES
                    (
                        '99999300-0000-0000-0000-000000000001',
                        :customer_id,
                        '2026-11-09',
                        450,
                        9,
                        1,
                        0
                    ),
                    (
                        '99999300-0000-0000-0000-000000000002',
                        :customer_id,
                        '2026-11-10',
                        450,
                        9,
                        0,
                        0
                    )
            """),
            {"customer_id": customer_id},
        )

        # One usage event, one support event, and one late-payment event.
        connection.execute(
            text("""
                INSERT INTO raw.live_events (
                    event_id,
                    customer_id,
                    event_type,
                    usage_minutes,
                    data_gb,
                    created_at
                )
                VALUES
                    (
                        '99999300-0000-0000-0000-000000000003',
                        :customer_id,
                        'usage',
                        300,
                        6,
                        '2026-11-12 10:00:00+00'
                    ),
                    (
                        '99999300-0000-0000-0000-000000000004',
                        :customer_id,
                        'support',
                        0,
                        0,
                        '2026-11-13 10:00:00+00'
                    ),
                    (
                        '99999300-0000-0000-0000-000000000005',
                        :customer_id,
                        'late_payment',
                        0,
                        0,
                        '2026-11-13 11:00:00+00'
                    )
            """),
            {"customer_id": customer_id},
        )

    yield customer_id

    with test_engine.begin() as connection:
        connection.execute(
            text("""
                DELETE FROM raw.live_events
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )

        connection.execute(
            text("""
                DELETE FROM raw.daily_activity
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )

        connection.execute(text("""
                DROP TABLE IF EXISTS analytics.ml_customer_churn_dataset
                CASCADE
            """))

        connection.execute(
            text("""
                DELETE FROM raw.customers
                WHERE customer_id = :customer_id
            """),
            {"customer_id": customer_id},
        )
