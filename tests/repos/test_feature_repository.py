"""
Test purpose:
    Verify FeatureRepository retrieves customer features correctly,
    including historical and real-time activity calculations.

When to create:
    When creating or modifying feature repository integration tests.

When to run:
    - After modifying FeatureRepository.
    - After modifying CUSTOMER_FEATURE_QUERY.
    - After changing the analytics ML dataset model.
    - Before testing services that depend on FeatureRepository.

Related application files:
    src/telecom_churn_app/repositories/feature_repository.py
    dbt/telecom/models/marts/ml/ml_customer_churn_dataset.sql
    infra/create_schema.sql
"""

from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from telecom_churn_app.repositories.feature_repository import FeatureRepository

TEST_CUSTOMER_ID = 999999999


@pytest.fixture
def feature_repository(
    test_engine: Engine,
) -> Iterator[FeatureRepository]:
    """Create isolated test data for FeatureRepository."""

    with test_engine.begin() as connection:
        connection.execute(text("""
                CREATE TABLE analytics.ml_customer_churn_dataset (
                    customer_id BIGINT PRIMARY KEY,
                    age INTEGER NOT NULL,
                    region VARCHAR(50) NOT NULL,
                    plan_type VARCHAR(50) NOT NULL,
                    contract_type VARCHAR(50) NOT NULL,
                    tenure_months INTEGER NOT NULL,
                    monthly_fee NUMERIC(10, 2) NOT NULL,
                    autopay INTEGER NOT NULL,
                    total_usage_minutes NUMERIC(12, 2) NOT NULL,
                    total_data_gb NUMERIC(12, 2) NOT NULL,
                    total_support_calls INTEGER NOT NULL,
                    total_late_payments INTEGER NOT NULL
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
                    'Premium',
                    'Annual',
                    24,
                    500.00,
                    1,
                    300.00,
                    30.00,
                    2,
                    1
                )
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

    try:
        yield FeatureRepository(engine=test_engine)

    finally:
        with test_engine.begin() as connection:
            connection.execute(text("""
                    DROP TABLE IF EXISTS
                    analytics.ml_customer_churn_dataset
                """))


def test_get_customer_features(
    test_engine: Engine,
    feature_repository: FeatureRepository,
) -> None:
    """Verify historical and live features are combined correctly."""

    with test_engine.begin() as connection:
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
                    'Premium',
                    'Annual',
                    24,
                    500.00,
                    1,
                    0
                )
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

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
                        'test-feature-history-1',
                        :customer_id,
                        '2026-12-01',
                        100,
                        10,
                        1,
                        0
                    ),
                    (
                        'test-feature-history-2',
                        :customer_id,
                        '2026-12-02',
                        200,
                        20,
                        0,
                        1
                    )
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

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
                        'test-feature-live-usage',
                        :customer_id,
                        'usage',
                        50,
                        5,
                        '2026-12-03 10:00:00+00'
                    ),
                    (
                        'test-feature-live-support',
                        :customer_id,
                        'support',
                        0,
                        0,
                        '2026-12-03 11:00:00+00'
                    ),
                    (
                        'test-feature-live-payment',
                        :customer_id,
                        'late_payment',
                        0,
                        0,
                        '2026-12-03 12:00:00+00'
                    )
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

    result = feature_repository.get_customer_features(TEST_CUSTOMER_ID)

    assert result is not None

    assert result["customer_id"] == TEST_CUSTOMER_ID
    assert result["age"] == 30
    assert result["region"] == "Cairo"
    assert result["plan_type"] == "Premium"

    assert float(result["total_usage_minutes"]) == 350.0
    assert float(result["total_data_gb"]) == 35.0

    assert result["total_support_calls"] == 3
    assert result["total_late_payments"] == 2

    assert float(result["avg_usage_minutes"]) == pytest.approx(116.6667, rel=1e-4)
    assert float(result["avg_data_gb"]) == pytest.approx(11.6667, rel=1e-4)

    assert result["activity_days"] == 3

    with test_engine.begin() as connection:
        connection.execute(
            text("""
                DELETE FROM raw.live_events
                WHERE customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

        connection.execute(
            text("""
                DELETE FROM raw.daily_activity
                WHERE customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )

        connection.execute(
            text("""
                DELETE FROM raw.customers
                WHERE customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID},
        )


def test_unknown_customer_returns_none(
    feature_repository: FeatureRepository,
) -> None:
    """Verify an unknown customer returns None."""

    result = feature_repository.get_customer_features(999999998)

    assert result is None
