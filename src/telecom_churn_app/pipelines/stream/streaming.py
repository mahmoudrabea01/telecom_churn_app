"""Spark Structured Streaming application for customer activity events."""

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from telecom_churn_app.pipelines.stream.feature_writer import (
    write_micro_batch,
)

APP_NAME = "TelecomCustomerChurnStreaming"

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

ACTIVITY_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "customer-activity-events",
)

KAFKA_CONNECTOR_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"

SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"))

CHECKPOINT_LOCATION = os.getenv(
    "SPARK_CHECKPOINT_LOCATION",
    "/opt/project/data/checkpoints/activity-stream",
)

TRIGGER_INTERVAL = os.getenv(
    "SPARK_TRIGGER_INTERVAL",
    "5 seconds",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger(__name__)


def get_activity_event_schema() -> StructType:
    """Define the expected Kafka activity event structure."""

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


def create_spark_session() -> SparkSession:
    """Create a Spark session configured for Kafka streaming."""

    logger.info("Creating Spark session...")

    spark = (
        SparkSession.builder.appName(  # type: ignore[reportAttributeAccessIssue]
            APP_NAME
        )
        .config(
            "spark.jars.packages",
            KAFKA_CONNECTOR_PACKAGE,
        )
        .config(
            "spark.sql.shuffle.partitions",
            SHUFFLE_PARTITIONS,
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.streaming.stopGracefullyOnShutdown",
            "true",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        "Spark session created | version=%s | application=%s",
        spark.version,
        APP_NAME,
    )

    return spark


def read_activity_events(spark: SparkSession) -> DataFrame:
    """Read and deserialize customer activity events from Kafka."""

    logger.info(
        "Connecting to Kafka | servers=%s | topic=%s",
        KAFKA_BOOTSTRAP_SERVERS,
        ACTIVITY_TOPIC,
    )

    kafka_stream = (
        spark.readStream.format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", ACTIVITY_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_stream = (
        kafka_stream.withColumn(
            "raw_payload",
            col("value").cast("string"),
        )
        .withColumn(
            "event",
            from_json(
                col("raw_payload"),
                get_activity_event_schema(),
            ),
        )
        .select(
            "event.*",
            col("raw_payload"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
    )

    logger.info("Kafka activity stream schema configured.")

    return parsed_stream


def start_streaming_query(
    events: DataFrame,
):
    """Start processing Kafka events through the micro-batch writer."""

    logger.info(
        "Starting streaming query | checkpoint=%s | trigger=%s",
        CHECKPOINT_LOCATION,
        TRIGGER_INTERVAL,
    )

    query = (
        events.writeStream.outputMode("append")
        .foreachBatch(write_micro_batch)
        .option(
            "checkpointLocation",
            CHECKPOINT_LOCATION,
        )
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    logger.info(
        "Streaming query started | query_id=%s",
        query.id,
    )

    return query


def main() -> None:
    """Run the customer activity streaming application."""

    spark = create_spark_session()
    query = None

    try:
        events = read_activity_events(spark)

        query = start_streaming_query(events)

        logger.info("Streaming application is running.")

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Shutdown requested by user.")

    except Exception:
        logger.exception("Streaming application failed.")
        raise

    finally:
        if query is not None and query.isActive:
            logger.info("Stopping streaming query...")
            query.stop()

        logger.info("Stopping Spark session...")
        spark.stop()

        logger.info("Streaming application stopped.")


if __name__ == "__main__":
    main()
