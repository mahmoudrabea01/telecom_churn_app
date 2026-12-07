"""
Tests for live customer feature aggregation.

Purpose:
    Verify streaming events are validated, filtered, deduplicated,
    and aggregated into incremental customer-level features.

Create or update these tests when:
    - Adding or changing supported streaming event types.
    - Changing event validation or deduplication.
    - Changing customer-level feature aggregation.
    - Changing feature names or aggregation rules.

Run:
    Inside the Spark Docker environment:
    pytest tests/stream/test_live_features.py -v

Related application files:
    src/telecom_churn_app/pipelines/stream/live_features.py
    src/telecom_churn_app/pipelines/stream/streaming.py
"""

from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from telecom_churn_app.pipelines.stream.live_features import (
    aggregate_live_features,
)


@pytest.fixture(scope="session")
def spark():
    """Create a local Spark session for streaming feature tests."""

    session = (
        SparkSession.builder.master("local[1]")
        .appName("Telecom-Churn-Live-Features-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def event_schema():
    """Define the same event schema used by the streaming application."""

    return StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("customer_id", LongType(), True),
            StructField("event_type", StringType(), True),
            StructField("usage_minutes", DoubleType(), True),
            StructField("data_gb", DoubleType(), True),
            StructField("created_at", TimestampType(), True),
        ]
    )


@pytest.fixture
def valid_events(spark, event_schema):
    """Create representative usage, support, and late-payment events."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    rows = [
        ("event-1", 73, "usage", 100.0, 5.0, timestamp),
        ("event-2", 73, "usage", 150.0, 7.0, timestamp),
        ("event-3", 73, "support", None, None, timestamp),
        ("event-4", 73, "late_payment", None, None, timestamp),
        ("event-5", 74, "usage", 200.0, 10.0, timestamp),
    ]

    return spark.createDataFrame(rows, schema=event_schema)


# --------------------------------------------------
# Event aggregation tests
# --------------------------------------------------


def test_aggregate_usage_events(spark, event_schema):
    """Usage events contribute to usage minutes and data totals."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-2", 73, "usage", 150.0, 7.0, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["customer_id"] == 73
    assert result["live_usage_minutes"] == 250.0
    assert result["live_data_gb"] == 12.0
    assert result["live_support_calls"] == 0
    assert result["live_late_payments"] == 0
    assert result["event_count"] == 2


def test_aggregate_support_events(spark, event_schema):
    """Support events increment the support-call count."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "support", None, None, timestamp),
            ("event-2", 73, "support", None, None, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_support_calls"] == 2
    assert result["live_usage_minutes"] == 0.0
    assert result["live_data_gb"] == 0.0
    assert result["event_count"] == 2


def test_aggregate_late_payment_events(spark, event_schema):
    """Late-payment events increment the late-payment count."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "late_payment", None, None, timestamp),
            ("event-2", 73, "late_payment", None, None, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_late_payments"] == 2
    assert result["live_support_calls"] == 0
    assert result["event_count"] == 2


def test_aggregate_multiple_event_types(valid_events):
    """Different event types are aggregated into the same customer record."""

    results = {
        row["customer_id"]: row.asDict()
        for row in aggregate_live_features(valid_events).collect()
    }

    customer = results[73]

    assert customer["live_usage_minutes"] == 250.0
    assert customer["live_data_gb"] == 12.0
    assert customer["live_support_calls"] == 1
    assert customer["live_late_payments"] == 1
    assert customer["event_count"] == 4


def test_aggregate_multiple_customers(valid_events):
    """Events belonging to different customers are aggregated separately."""

    results = {
        row["customer_id"]: row.asDict()
        for row in aggregate_live_features(valid_events).collect()
    }

    assert len(results) == 2

    assert results[73]["live_usage_minutes"] == 250.0
    assert results[74]["live_usage_minutes"] == 200.0

    assert results[73]["event_count"] == 4
    assert results[74]["event_count"] == 1


# --------------------------------------------------
# Validation and deduplication tests
# --------------------------------------------------


def test_aggregate_removes_duplicate_event_ids(spark, event_schema):
    """Duplicate event IDs are counted only once."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_usage_minutes"] == 100.0
    assert result["live_data_gb"] == 5.0
    assert result["event_count"] == 1


def test_aggregate_ignores_null_event_ids(spark, event_schema):
    """Events without an event ID are excluded."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            (None, 73, "usage", 500.0, 20.0, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_usage_minutes"] == 100.0
    assert result["event_count"] == 1


def test_aggregate_ignores_null_customer_ids(spark, event_schema):
    """Events without a customer ID are excluded."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-2", None, "usage", 500.0, 20.0, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).collect()

    assert len(result) == 1
    assert result[0]["customer_id"] == 73
    assert result[0]["event_count"] == 1


def test_aggregate_ignores_invalid_event_types(spark, event_schema):
    """Events with unsupported event types are excluded."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-2", 73, "unknown", 500.0, 20.0, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_usage_minutes"] == 100.0
    assert result["event_count"] == 1


def test_aggregate_treats_null_usage_values_as_zero(spark, event_schema):
    """Null usage values do not produce null aggregate totals."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    events = spark.createDataFrame(
        [
            ("event-1", 73, "usage", None, None, timestamp),
        ],
        schema=event_schema,
    )

    result = aggregate_live_features(events).first()

    assert result["live_usage_minutes"] == 0.0
    assert result["live_data_gb"] == 0.0
    assert result["event_count"] == 1


# --------------------------------------------------
# Timestamp and schema tests
# --------------------------------------------------


def test_aggregate_returns_latest_event_timestamp(valid_events):
    """The output contains the latest event timestamp per customer."""

    result = aggregate_live_features(valid_events)

    customer = result.filter("customer_id = 73").first()

    assert customer["last_event_at"] is not None


def test_aggregate_rejects_missing_required_columns(spark):
    """Missing event columns raise a descriptive ValueError."""

    events = spark.createDataFrame(
        [(73, "usage")],
        ["customer_id", "event_type"],
    )

    with pytest.raises(
        ValueError,
        match="Missing required event columns",
    ):
        aggregate_live_features(events)
