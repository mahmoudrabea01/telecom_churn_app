"""Transform streaming activity events into customer-level live features."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

VALID_EVENT_TYPES = (
    "usage",
    "support",
    "late_payment",
)


def aggregate_live_features(events: DataFrame) -> DataFrame:
    """Aggregate activity events into per-customer feature updates.

    The output represents incremental activity from the current
    micro-batch, not cumulative historical customer features.
    """

    required_columns = {
        "event_id",
        "customer_id",
        "event_type",
        "usage_minutes",
        "data_gb",
        "created_at",
    }

    missing_columns = required_columns.difference(events.columns)

    if missing_columns:
        raise ValueError(f"Missing required event columns: {sorted(missing_columns)}")

    valid_events = (
        events.filter(F.col("event_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .filter(F.col("event_type").isin(*VALID_EVENT_TYPES))
        .dropDuplicates(["event_id"])
    )

    live_features = valid_events.groupBy("customer_id").agg(
        F.sum(
            F.when(
                F.col("event_type") == "usage",
                F.coalesce(F.col("usage_minutes"), F.lit(0.0)),
            ).otherwise(0.0)
        ).alias("live_usage_minutes"),
        F.sum(
            F.when(
                F.col("event_type") == "usage",
                F.coalesce(F.col("data_gb"), F.lit(0.0)),
            ).otherwise(0.0)
        ).alias("live_data_gb"),
        F.sum(
            F.when(
                F.col("event_type") == "support",
                1,
            ).otherwise(0)
        ).alias("live_support_calls"),
        F.sum(
            F.when(
                F.col("event_type") == "late_payment",
                1,
            ).otherwise(0)
        ).alias("live_late_payments"),
        F.count("*").alias("event_count"),
        F.max("created_at").alias("last_event_at"),
    )

    return live_features
