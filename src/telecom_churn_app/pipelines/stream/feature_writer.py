"""Persist streaming events and publish live customer features."""

import json
import logging
import os
from collections.abc import Iterator

import psycopg2
from kafka import KafkaProducer
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, Row

from telecom_churn_app.pipelines.stream.live_features import (
    aggregate_live_features,
)

logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "DB_TELECOM"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", ""),
}

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

CUSTOMER_FEATURES_TOPIC = os.getenv(
    "CUSTOMER_FEATURES_TOPIC",
    "customer-features",
)

INSERT_LIVE_EVENTS_QUERY = """
    INSERT INTO raw.live_events (
        event_id,
        customer_id,
        event_type,
        usage_minutes,
        data_gb,
        created_at
    )
    VALUES %s
    ON CONFLICT (event_id) DO NOTHING
"""


def _write_event_partition(rows: Iterator[Row]) -> None:
    """Insert one Spark partition of events into PostgreSQL."""

    connection = None

    try:
        connection = psycopg2.connect(**DB_CONFIG)

        with connection.cursor() as cursor:
            values = [
                (
                    row.event_id,
                    row.customer_id,
                    row.event_type,
                    row.usage_minutes,
                    row.data_gb,
                    row.created_at,
                )
                for row in rows
            ]

            if not values:
                return

            execute_values(
                cursor,
                INSERT_LIVE_EVENTS_QUERY,
                values,
                page_size=500,
            )

        connection.commit()

    except Exception:
        if connection is not None:
            connection.rollback()
        raise

    finally:
        if connection is not None:
            connection.close()


def write_events_to_postgres(events: DataFrame) -> None:
    """Persist raw activity events in PostgreSQL."""

    selected_events = events.select(
        "event_id",
        "customer_id",
        "event_type",
        "usage_minutes",
        "data_gb",
        "created_at",
    )

    selected_events.foreachPartition(_write_event_partition)


def _json_serializer(value: object) -> bytes:
    """Serialize feature messages into JSON bytes."""

    return json.dumps(value, default=str).encode("utf-8")


def publish_live_features(
    features: DataFrame,
    batch_id: int,
) -> None:
    """Publish customer-level feature updates to Kafka."""

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=_json_serializer,
        acks="all",
        retries=5,
    )

    try:
        for row in features.toLocalIterator():
            feature_payload = row.asDict(recursive=True)

            feature_payload["batch_id"] = batch_id

            producer.send(
                CUSTOMER_FEATURES_TOPIC,
                key=feature_payload["customer_id"],
                value=feature_payload,
            )

        producer.flush()

        logger.info(
            "Published customer features | batch_id=%s",
            batch_id,
        )

    finally:
        producer.close()


def write_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
) -> None:
    """Process one Structured Streaming micro-batch."""

    if batch_df.isEmpty():
        logger.info("Skipping empty micro-batch | batch_id=%s", batch_id)
        return

    valid_events = (
        batch_df.filter("event_id IS NOT NULL")
        .filter("customer_id IS NOT NULL")
        .filter("event_type IN ('usage', 'support', 'late_payment')")
        .dropDuplicates(["event_id"])
    )

    if valid_events.isEmpty():
        logger.warning(
            "No valid events in micro-batch | batch_id=%s",
            batch_id,
        )
        return

    # 1. Preserve the original activity events.
    write_events_to_postgres(valid_events)

    # 2. Calculate customer-level incremental features.
    live_features = aggregate_live_features(valid_events)

    # 3. Publish feature updates to Kafka.
    publish_live_features(live_features, batch_id)

    logger.info(
        "Micro-batch processed successfully | batch_id=%s",
        batch_id,
    )
