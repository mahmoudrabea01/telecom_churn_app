"""
Tests for the Spark Structured Streaming application.

Purpose:
    Verify Spark configuration, Kafka source configuration,
    event deserialization, streaming query setup, and application
    startup and shutdown behavior.

Create or update these tests when:
    - Changing the Kafka source or event schema.
    - Changing Spark session configuration.
    - Changing checkpoint or trigger settings.
    - Changing the streaming query lifecycle.
    - Changing application startup or shutdown behavior.

Run:
    Inside the Spark Docker environment:
    pytest tests/stream/test_streaming.py -v

Related application files:
    src/telecom_churn_app/pipelines/stream/streaming.py
    src/telecom_churn_app/pipelines/stream/feature_writer.py
"""

from unittest.mock import MagicMock, call

import pytest
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from telecom_churn_app.pipelines.stream import streaming

# --------------------------------------------------
# Event schema tests
# --------------------------------------------------


def test_get_activity_event_schema():
    """The Kafka event schema contains all expected fields and types."""

    schema = streaming.get_activity_event_schema()

    expected_schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("customer_id", LongType(), True),
            StructField("event_type", StringType(), True),
            StructField("usage_minutes", DoubleType(), True),
            StructField("data_gb", DoubleType(), True),
            StructField("created_at", TimestampType(), True),
        ]
    )

    assert schema == expected_schema


# --------------------------------------------------
# Spark session tests
# --------------------------------------------------


def test_create_spark_session(monkeypatch):
    """Spark is created with the required streaming configuration."""

    spark = MagicMock()
    builder = MagicMock()

    builder.appName.return_value = builder
    builder.config.return_value = builder
    builder.getOrCreate.return_value = spark

    monkeypatch.setattr(
        streaming.SparkSession,
        "builder",
        builder,
    )

    result = streaming.create_spark_session()

    assert result is spark

    builder.appName.assert_called_once_with(streaming.APP_NAME)

    assert builder.config.call_args_list == [
        call("spark.jars.packages", streaming.KAFKA_CONNECTOR_PACKAGE),
        call("spark.sql.shuffle.partitions", streaming.SHUFFLE_PARTITIONS),
        call("spark.sql.session.timeZone", "UTC"),
        call("spark.streaming.stopGracefullyOnShutdown", "true"),
    ]

    spark.sparkContext.setLogLevel.assert_called_once_with("WARN")
    builder.getOrCreate.assert_called_once()


# --------------------------------------------------
# Kafka source tests
# --------------------------------------------------


def test_read_activity_events_configures_kafka_source(monkeypatch):
    """The streaming DataFrame reads from the configured Kafka topic."""

    spark = MagicMock()
    kafka_stream = MagicMock()
    parsed_stream = MagicMock()

    spark.readStream.format.return_value = kafka_stream

    kafka_stream.option.return_value = kafka_stream
    kafka_stream.load.return_value = kafka_stream
    kafka_stream.withColumn.return_value = kafka_stream
    kafka_stream.select.return_value = parsed_stream

    col_mock = MagicMock(side_effect=lambda name: MagicMock(name=f"column_{name}"))

    monkeypatch.setattr(streaming, "col", col_mock)
    monkeypatch.setattr(
        streaming,
        "from_json",
        MagicMock(return_value=MagicMock(name="parsed_event")),
    )

    result = streaming.read_activity_events(spark)

    assert result is parsed_stream

    spark.readStream.format.assert_called_once_with("kafka")

    assert kafka_stream.option.call_args_list == [
        call(
            "kafka.bootstrap.servers",
            streaming.KAFKA_BOOTSTRAP_SERVERS,
        ),
        call("subscribe", streaming.ACTIVITY_TOPIC),
        call("startingOffsets", "latest"),
    ]

    kafka_stream.load.assert_called_once_with()


def test_read_activity_events_deserializes_payload(monkeypatch):
    """Kafka values are converted from JSON strings into structured events."""

    spark = MagicMock()
    kafka_stream = MagicMock()
    parsed_stream = MagicMock()

    spark.readStream.format.return_value = kafka_stream

    kafka_stream.option.return_value = kafka_stream
    kafka_stream.load.return_value = kafka_stream
    kafka_stream.withColumn.return_value = kafka_stream
    kafka_stream.select.return_value = parsed_stream

    # Reuse the same column objects across all calls.
    columns = {
        name: MagicMock(name=f"column_{name}")
        for name in (
            "value",
            "raw_payload",
            "topic",
            "partition",
            "offset",
            "timestamp",
        )
    }

    col_mock = MagicMock(side_effect=lambda name: columns[name])

    from_json_mock = MagicMock(return_value="parsed-event")

    monkeypatch.setattr(streaming, "col", col_mock)
    monkeypatch.setattr(streaming, "from_json", from_json_mock)

    result = streaming.read_activity_events(spark)

    assert result is parsed_stream

    # Verify payload conversion.
    columns["value"].cast.assert_called_once_with("string")

    # Verify JSON deserialization.
    from_json_mock.assert_called_once_with(
        columns["raw_payload"],
        streaming.get_activity_event_schema(),
    )

    # Verify selected event and Kafka metadata columns.
    selected_columns = kafka_stream.select.call_args.args

    assert selected_columns[0] == "event.*"
    assert selected_columns[1] is columns["raw_payload"]
    assert selected_columns[2] is columns["topic"].alias.return_value
    assert selected_columns[3] is columns["partition"].alias.return_value
    assert selected_columns[4] is columns["offset"].alias.return_value
    assert selected_columns[5] is columns["timestamp"].alias.return_value

    assert len(selected_columns) == 6

    # Verify all expected source columns were requested.
    assert col_mock.call_args_list == [
        call("value"),
        call("raw_payload"),
        call("raw_payload"),
        call("topic"),
        call("partition"),
        call("offset"),
        call("timestamp"),
    ]


# --------------------------------------------------
# Streaming query tests
# --------------------------------------------------


def test_start_streaming_query_configures_writer(monkeypatch):
    """The query uses append mode, foreachBatch, checkpoint, and trigger."""

    events = MagicMock()
    writer = MagicMock()
    query = MagicMock()

    events.writeStream.outputMode.return_value = writer
    writer.foreachBatch.return_value = writer
    writer.option.return_value = writer
    writer.trigger.return_value = writer
    writer.start.return_value = query

    write_micro_batch_mock = MagicMock()

    monkeypatch.setattr(
        streaming,
        "write_micro_batch",
        write_micro_batch_mock,
    )

    result = streaming.start_streaming_query(events)

    assert result is query

    events.writeStream.outputMode.assert_called_once_with("append")

    writer.foreachBatch.assert_called_once_with(write_micro_batch_mock)

    writer.option.assert_called_once_with(
        "checkpointLocation",
        streaming.CHECKPOINT_LOCATION,
    )

    writer.trigger.assert_called_once_with(processingTime=streaming.TRIGGER_INTERVAL)

    writer.start.assert_called_once_with()


# --------------------------------------------------
# Application lifecycle tests
# --------------------------------------------------


def test_main_runs_and_stops_spark(monkeypatch):
    """Normal execution waits for termination and cleans up resources."""

    spark = MagicMock()
    events = MagicMock()

    query = MagicMock()
    query.isActive = True

    create_spark_mock = MagicMock(return_value=spark)
    read_events_mock = MagicMock(return_value=events)
    start_query_mock = MagicMock(return_value=query)

    monkeypatch.setattr(
        streaming,
        "create_spark_session",
        create_spark_mock,
    )
    monkeypatch.setattr(
        streaming,
        "read_activity_events",
        read_events_mock,
    )
    monkeypatch.setattr(
        streaming,
        "start_streaming_query",
        start_query_mock,
    )

    streaming.main()

    create_spark_mock.assert_called_once_with()
    read_events_mock.assert_called_once_with(spark)
    start_query_mock.assert_called_once_with(events)

    query.awaitTermination.assert_called_once_with()
    query.stop.assert_called_once_with()
    spark.stop.assert_called_once_with()


def test_main_handles_keyboard_interrupt(monkeypatch):
    """A keyboard interrupt is handled and Spark is stopped."""

    spark = MagicMock()
    events = MagicMock()
    query = MagicMock()

    query.isActive = True
    query.awaitTermination.side_effect = KeyboardInterrupt()

    monkeypatch.setattr(
        streaming,
        "create_spark_session",
        MagicMock(return_value=spark),
    )
    monkeypatch.setattr(
        streaming,
        "read_activity_events",
        MagicMock(return_value=events),
    )
    monkeypatch.setattr(
        streaming,
        "start_streaming_query",
        MagicMock(return_value=query),
    )

    streaming.main()

    query.stop.assert_called_once_with()
    spark.stop.assert_called_once_with()


def test_main_stops_resources_when_application_fails(monkeypatch):
    """An application failure is propagated after resource cleanup."""

    spark = MagicMock()
    events = MagicMock()
    query = MagicMock()

    query.isActive = True
    query.awaitTermination.side_effect = RuntimeError("Streaming failure")

    monkeypatch.setattr(
        streaming,
        "create_spark_session",
        MagicMock(return_value=spark),
    )
    monkeypatch.setattr(
        streaming,
        "read_activity_events",
        MagicMock(return_value=events),
    )
    monkeypatch.setattr(
        streaming,
        "start_streaming_query",
        MagicMock(return_value=query),
    )

    with pytest.raises(RuntimeError, match="Streaming failure"):
        streaming.main()

    query.stop.assert_called_once_with()
    spark.stop.assert_called_once_with()


def test_main_does_not_stop_inactive_query(monkeypatch):
    """An already inactive query is not stopped again."""

    spark = MagicMock()
    events = MagicMock()
    query = MagicMock()

    query.isActive = False

    monkeypatch.setattr(
        streaming,
        "create_spark_session",
        MagicMock(return_value=spark),
    )
    monkeypatch.setattr(
        streaming,
        "read_activity_events",
        MagicMock(return_value=events),
    )
    monkeypatch.setattr(
        streaming,
        "start_streaming_query",
        MagicMock(return_value=query),
    )

    streaming.main()

    query.awaitTermination.assert_called_once_with()
    query.stop.assert_not_called()
    spark.stop.assert_called_once_with()
