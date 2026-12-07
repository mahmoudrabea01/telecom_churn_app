"""
Test purpose:
    Validate shared application constants used by ML, prediction,
    streaming, and database components.

When to create:
    When creating or modifying core/constants.py.

When to run:
    - After adding or removing model features.
    - After changing prediction risk thresholds.
    - After changing Kafka event types.
    - After changing database schema names.

Related application files:
    src/telecom_churn_app/core/constants.py
"""

from telecom_churn_app.core.constants import (
    ANALYTICS_SCHEMA,
    CATEGORICAL_FEATURES,
    HIGH_RISK_THRESHOLD,
    LIVE_EVENT_TYPES,
    LOW_RISK_THRESHOLD,
    MODEL_FEATURES,
    NUMERIC_FEATURES,
    RAW_SCHEMA,
    SERVING_SCHEMA,
)


def test_model_feature_definitions() -> None:
    """Verify categorical, numerical, and combined model features."""

    assert CATEGORICAL_FEATURES == (
        "region",
        "plan_type",
        "contract_type",
    )

    assert NUMERIC_FEATURES == (
        "age",
        "tenure_months",
        "monthly_fee",
        "autopay",
        "avg_daily_minutes",
        "avg_daily_data_gb",
        "support_calls_30d",
        "late_payments_30d",
        "days_since_last_activity",
    )

    assert MODEL_FEATURES == (CATEGORICAL_FEATURES + NUMERIC_FEATURES)


def test_model_features_have_no_duplicates() -> None:
    """Ensure every model feature appears only once."""

    assert len(MODEL_FEATURES) == len(set(MODEL_FEATURES))


def test_risk_thresholds_are_valid() -> None:
    """Verify risk thresholds form valid probability boundaries."""

    assert 0 <= LOW_RISK_THRESHOLD < HIGH_RISK_THRESHOLD <= 1


def test_live_event_types() -> None:
    """Verify supported real-time event types."""

    assert LIVE_EVENT_TYPES == (
        "usage",
        "support",
        "late_payment",
    )

    assert len(LIVE_EVENT_TYPES) == len(set(LIVE_EVENT_TYPES))


def test_database_schema_names() -> None:
    """Verify application database schema names."""

    assert RAW_SCHEMA == "raw"
    assert ANALYTICS_SCHEMA == "analytics"
    assert SERVING_SCHEMA == "serving"
