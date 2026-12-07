"""
Tests for the streaming feature writer.

Purpose:
    Verify raw streaming events are persisted to PostgreSQL,
    aggregated customer features are published to Kafka, and
    Structured Streaming micro-batches are processed correctly.

Create or update these tests when:
    - Changing PostgreSQL event persistence.
    - Changing Kafka producer configuration or serialization.
    - Changing feature publishing behavior.
    - Changing micro-batch validation or orchestration.

Run:
    Inside the Spark Docker environment:
    pytest tests/stream/test_feature_writer.py -v

Related application files:
    src/telecom_churn_app/pipelines/stream/feature_writer.py
    src/telecom_churn_app/pipelines/stream/live_features.py
    src/telecom_churn_app/pipelines/stream/streaming.py
"""

import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from telecom_churn_app.pipelines.stream import feature_writer


@pytest.fixture(scope="session")
def spark():
    """Create a local Spark session for streaming writer tests."""

    session = (
        SparkSession.builder.master("local[1]")
        .appName("Telecom-Churn-Feature-Writer-Tests")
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
    """Define the streaming activity event schema."""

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
def sample_events(spark, event_schema):
    """Create representative streaming events."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    rows = [
        ("event-1", 73, "usage", 100.0, 5.0, timestamp),
        ("event-2", 73, "support", None, None, timestamp),
        ("event-3", 74, "usage", 200.0, 10.0, timestamp),
    ]

    return spark.createDataFrame(rows, schema=event_schema)


# --------------------------------------------------
# PostgreSQL partition writer tests
# --------------------------------------------------


def test_write_event_partition_inserts_and_commits(monkeypatch):
    """A nonempty partition is inserted and committed."""

    cursor = MagicMock()
    connection = MagicMock()

    connection.cursor.return_value.__enter__.return_value = cursor

    connect_mock = MagicMock(return_value=connection)
    execute_values_mock = MagicMock()

    monkeypatch.setattr(feature_writer.psycopg2, "connect", connect_mock)
    monkeypatch.setattr(feature_writer, "execute_values", execute_values_mock)

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    rows = iter(
        [
            SimpleNamespace(
                event_id="event-1",
                customer_id=73,
                event_type="usage",
                usage_minutes=100.0,
                data_gb=5.0,
                created_at=timestamp,
            )
        ]
    )

    feature_writer._write_event_partition(rows)

    connect_mock.assert_called_once_with(**feature_writer.DB_CONFIG)

    execute_values_mock.assert_called_once()

    args = execute_values_mock.call_args

    assert args.args[0] is cursor
    assert args.args[1] == feature_writer.INSERT_LIVE_EVENTS_QUERY
    assert args.args[2] == [("event-1", 73, "usage", 100.0, 5.0, timestamp)]
    assert args.kwargs["page_size"] == 500

    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_write_event_partition_skips_empty_partition(monkeypatch):
    """An empty partition does not execute an INSERT or commit."""

    cursor = MagicMock()
    connection = MagicMock()

    connection.cursor.return_value.__enter__.return_value = cursor

    connect_mock = MagicMock(return_value=connection)
    execute_values_mock = MagicMock()

    monkeypatch.setattr(feature_writer.psycopg2, "connect", connect_mock)
    monkeypatch.setattr(feature_writer, "execute_values", execute_values_mock)

    feature_writer._write_event_partition(iter([]))

    connect_mock.assert_called_once()

    execute_values_mock.assert_not_called()
    connection.commit.assert_not_called()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()


def test_write_event_partition_rolls_back_on_failure(monkeypatch):
    """A database insertion failure rolls back and closes the connection."""

    cursor = MagicMock()
    connection = MagicMock()

    connection.cursor.return_value.__enter__.return_value = cursor

    monkeypatch.setattr(
        feature_writer.psycopg2,
        "connect",
        MagicMock(return_value=connection),
    )

    monkeypatch.setattr(
        feature_writer,
        "execute_values",
        MagicMock(side_effect=RuntimeError("Database insertion failed")),
    )

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    rows = iter(
        [
            SimpleNamespace(
                event_id="event-1",
                customer_id=73,
                event_type="usage",
                usage_minutes=100.0,
                data_gb=5.0,
                created_at=timestamp,
            )
        ]
    )

    with pytest.raises(RuntimeError, match="Database insertion failed"):
        feature_writer._write_event_partition(rows)

    connection.commit.assert_not_called()
    connection.rollback.assert_called_once()
    connection.close.assert_called_once()


def test_write_event_partition_closes_connection_when_connect_fails(
    monkeypatch,
):
    """A connection failure propagates without using an invalid connection."""

    connect_mock = MagicMock(side_effect=RuntimeError("Database unavailable"))

    monkeypatch.setattr(feature_writer.psycopg2, "connect", connect_mock)

    with pytest.raises(RuntimeError, match="Database unavailable"):
        feature_writer._write_event_partition(iter([]))

    connect_mock.assert_called_once()


# --------------------------------------------------
# DataFrame to PostgreSQL tests
# --------------------------------------------------


def test_write_events_to_postgres_selects_required_columns(monkeypatch):
    """Only the required event columns are sent to PostgreSQL."""

    selected_events = MagicMock()
    events = MagicMock()

    events.select.return_value = selected_events

    foreach_partition_mock = MagicMock()
    selected_events.foreachPartition = foreach_partition_mock

    monkeypatch.setattr(
        feature_writer,
        "_write_event_partition",
        MagicMock(),
    )

    feature_writer.write_events_to_postgres(events)

    events.select.assert_called_once_with(
        "event_id",
        "customer_id",
        "event_type",
        "usage_minutes",
        "data_gb",
        "created_at",
    )

    foreach_partition_mock.assert_called_once_with(
        feature_writer._write_event_partition
    )


# --------------------------------------------------
# JSON serialization tests
# --------------------------------------------------


def test_json_serializer_returns_utf8_json_bytes():
    """Feature payloads are serialized into UTF-8 JSON bytes."""

    payload = {
        "customer_id": 73,
        "live_usage_minutes": 250.0,
        "event_count": 2,
    }

    result = feature_writer._json_serializer(payload)

    assert isinstance(result, bytes)
    assert json.loads(result.decode("utf-8")) == payload


def test_json_serializer_handles_datetime_values():
    """Datetime values are serialized using the configured string fallback."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    payload = {
        "customer_id": 73,
        "last_event_at": timestamp,
    }

    result = feature_writer._json_serializer(payload)
    decoded = json.loads(result.decode("utf-8"))

    assert decoded["customer_id"] == 73
    assert decoded["last_event_at"] == str(timestamp)


# --------------------------------------------------
# Kafka publishing tests
# --------------------------------------------------


def test_publish_live_features_sends_customer_messages(monkeypatch):
    """Each customer feature row is published with its customer ID as key."""

    rows = [
        Row(
            customer_id=73,
            live_usage_minutes=250.0,
            event_count=2,
        ),
        Row(
            customer_id=74,
            live_usage_minutes=200.0,
            event_count=1,
        ),
    ]

    features = MagicMock()
    features.toLocalIterator.return_value = iter(rows)

    producer = MagicMock()
    producer_factory = MagicMock(return_value=producer)

    monkeypatch.setattr(
        feature_writer,
        "KafkaProducer",
        producer_factory,
    )

    feature_writer.publish_live_features(features, batch_id=10)

    producer_factory.assert_called_once()

    config = producer_factory.call_args.kwargs

    assert config["bootstrap_servers"] == (feature_writer.KAFKA_BOOTSTRAP_SERVERS)
    assert config["acks"] == "all"
    assert config["retries"] == 5

    assert producer.send.call_args_list == [
        call(
            feature_writer.CUSTOMER_FEATURES_TOPIC,
            key=73,
            value={
                "customer_id": 73,
                "live_usage_minutes": 250.0,
                "event_count": 2,
                "batch_id": 10,
            },
        ),
        call(
            feature_writer.CUSTOMER_FEATURES_TOPIC,
            key=74,
            value={
                "customer_id": 74,
                "live_usage_minutes": 200.0,
                "event_count": 1,
                "batch_id": 10,
            },
        ),
    ]

    producer.flush.assert_called_once()
    producer.close.assert_called_once()


def test_publish_live_features_closes_producer_on_failure(monkeypatch):
    """The Kafka producer is closed even when publishing fails."""

    features = MagicMock()
    features.toLocalIterator.return_value = iter(
        [Row(customer_id=73, live_usage_minutes=100.0)]
    )

    producer = MagicMock()
    producer.send.side_effect = RuntimeError("Kafka unavailable")

    monkeypatch.setattr(
        feature_writer,
        "KafkaProducer",
        MagicMock(return_value=producer),
    )

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        feature_writer.publish_live_features(features, batch_id=10)

    producer.flush.assert_not_called()
    producer.close.assert_called_once()


# --------------------------------------------------
# Micro-batch orchestration tests
# --------------------------------------------------


def test_write_micro_batch_skips_empty_batch(monkeypatch, spark, event_schema):
    """An empty micro-batch does not write to PostgreSQL or Kafka."""

    batch = spark.createDataFrame([], schema=event_schema)

    write_postgres_mock = MagicMock()
    publish_mock = MagicMock()

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        write_postgres_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        publish_mock,
    )

    feature_writer.write_micro_batch(batch, batch_id=10)

    write_postgres_mock.assert_not_called()
    publish_mock.assert_not_called()


def test_write_micro_batch_skips_batch_without_valid_events(
    monkeypatch,
    spark,
    event_schema,
):
    """A batch containing only invalid events is not persisted or published."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    batch = spark.createDataFrame(
        [
            (None, 73, "usage", 100.0, 5.0, timestamp),
            ("event-2", None, "usage", 100.0, 5.0, timestamp),
            ("event-3", 73, "unknown", 100.0, 5.0, timestamp),
        ],
        schema=event_schema,
    )

    write_postgres_mock = MagicMock()
    aggregate_mock = MagicMock()
    publish_mock = MagicMock()

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        write_postgres_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "aggregate_live_features",
        aggregate_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        publish_mock,
    )

    feature_writer.write_micro_batch(batch, batch_id=11)

    write_postgres_mock.assert_not_called()
    aggregate_mock.assert_not_called()
    publish_mock.assert_not_called()


def test_write_micro_batch_processes_valid_events_in_order(
    monkeypatch,
    sample_events,
):
    """Valid deduplicated events are persisted before features are published."""

    operations = []

    def capture_postgres(events):
        operations.append("postgres")

        captured_events = events.collect()

        assert len(captured_events) == 3

    def capture_aggregation(events):
        operations.append("aggregate")

        return MagicMock(name="aggregated_features")

    def capture_publish(features, batch_id):
        operations.append("kafka")

        assert batch_id == 12

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        capture_postgres,
    )
    monkeypatch.setattr(
        feature_writer,
        "aggregate_live_features",
        capture_aggregation,
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        capture_publish,
    )

    feature_writer.write_micro_batch(sample_events, batch_id=12)

    assert operations == ["postgres", "aggregate", "kafka"]


def test_write_micro_batch_deduplicates_events_before_persistence(
    monkeypatch,
    spark,
    event_schema,
):
    """Duplicate event IDs are removed before PostgreSQL persistence."""

    timestamp = datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)

    batch = spark.createDataFrame(
        [
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-1", 73, "usage", 100.0, 5.0, timestamp),
            ("event-2", 73, "support", None, None, timestamp),
        ],
        schema=event_schema,
    )

    captured = {}

    def capture_postgres(events):
        captured["events"] = events.collect()

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        capture_postgres,
    )
    monkeypatch.setattr(
        feature_writer,
        "aggregate_live_features",
        MagicMock(return_value=MagicMock()),
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        MagicMock(),
    )

    feature_writer.write_micro_batch(batch, batch_id=13)

    event_ids = [row["event_id"] for row in captured["events"]]

    assert len(event_ids) == 2
    assert len(event_ids) == len(set(event_ids))
    assert set(event_ids) == {"event-1", "event-2"}


def test_write_micro_batch_stops_when_postgres_write_fails(
    monkeypatch,
    sample_events,
):
    """A PostgreSQL failure prevents aggregation and Kafka publishing."""

    write_postgres_mock = MagicMock(side_effect=RuntimeError("Database unavailable"))
    aggregate_mock = MagicMock()
    publish_mock = MagicMock()

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        write_postgres_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "aggregate_live_features",
        aggregate_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        publish_mock,
    )

    with pytest.raises(RuntimeError, match="Database unavailable"):
        feature_writer.write_micro_batch(sample_events, batch_id=14)

    write_postgres_mock.assert_called_once()
    aggregate_mock.assert_not_called()
    publish_mock.assert_not_called()


def test_write_micro_batch_propagates_kafka_failure(
    monkeypatch,
    sample_events,
):
    """A Kafka publishing failure propagates after PostgreSQL persistence."""

    write_postgres_mock = MagicMock()
    aggregate_mock = MagicMock(return_value=MagicMock())

    publish_mock = MagicMock(side_effect=RuntimeError("Kafka unavailable"))

    monkeypatch.setattr(
        feature_writer,
        "write_events_to_postgres",
        write_postgres_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "aggregate_live_features",
        aggregate_mock,
    )
    monkeypatch.setattr(
        feature_writer,
        "publish_live_features",
        publish_mock,
    )

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        feature_writer.write_micro_batch(sample_events, batch_id=15)

    write_postgres_mock.assert_called_once()
    aggregate_mock.assert_called_once()
    publish_mock.assert_called_once()
