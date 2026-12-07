import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from telecom_churn_app.core.config import settings

logger = logging.getLogger(__name__)


# --------------------------------------------------
# Customer profiles schema
# --------------------------------------------------

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType(), True),
        StructField("age", IntegerType(), True),
        StructField("region", StringType(), True),
        StructField("plan_type", StringType(), True),
        StructField("contract_type", StringType(), True),
        StructField("tenure_months", IntegerType(), True),
        StructField("monthly_fee", DoubleType(), True),
        StructField("autopay", IntegerType(), True),
        StructField("churned", IntegerType(), True),
    ]
)


# --------------------------------------------------
# Daily activity schema
# --------------------------------------------------

ACTIVITY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("activity_date", DateType(), True),
        StructField("usage_minutes", DoubleType(), True),
        StructField("data_gb", DoubleType(), True),
        StructField("support_call", IntegerType(), True),
        StructField("late_payment", IntegerType(), True),
    ]
)


# --------------------------------------------------
# Data quality helpers
# --------------------------------------------------


def validate_required_columns(
    df: DataFrame,
    columns: list[str],
    dataset_name: str,
) -> None:
    """Check that required columns contain no null values."""

    for column in columns:
        has_null = df.filter(F.col(column).isNull()).limit(1).count() > 0

        if has_null:
            raise ValueError(f"{dataset_name}: Null values found in {column}")


def validate_unique_key(
    df: DataFrame,
    key: str,
    dataset_name: str,
) -> None:
    """Check that a key contains unique values."""

    has_duplicates = (
        df.groupBy(key).count().filter(F.col("count") > 1).limit(1).count() > 0
    )

    if has_duplicates:
        raise ValueError(f"{dataset_name}: Duplicate values found in {key}")


# --------------------------------------------------
# Customer profiles transformation
# --------------------------------------------------


def transform_customer_profiles(
    spark: SparkSession,
) -> DataFrame:

    source_file = settings.BRONZE_DIR / "customer_profiles.csv"

    if not source_file.is_file():
        raise FileNotFoundError(f"Customer profiles file not found: {source_file}")

    df = (
        spark.read.schema(CUSTOMER_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(source_file))
    )

    # Standardize categorical values
    for column in ["region", "plan_type", "contract_type"]:
        df = df.withColumn(
            column,
            F.trim(F.col(column)),
        )

    # Remove exact duplicate records
    df = df.dropDuplicates()

    # Validate required identifiers
    validate_required_columns(
        df,
        ["customer_id"],
        "customer_profiles",
    )

    # Validate customer identifier uniqueness
    validate_unique_key(
        df,
        "customer_id",
        "customer_profiles",
    )

    logger.info("Customer profiles transformation completed.")

    return df


# --------------------------------------------------
# Daily activity transformation
# --------------------------------------------------


def transform_daily_activity(
    spark: SparkSession,
) -> DataFrame:

    source_files = sorted(settings.BRONZE_DIR.glob("activity_*.csv"))

    if not source_files:
        raise FileNotFoundError("No activity CSV files found in Bronze.")

    df = (
        spark.read.schema(ACTIVITY_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv([str(file) for file in source_files])
    )

    # Remove surrounding whitespace from event IDs
    df = df.withColumn(
        "event_id",
        F.trim(F.col("event_id")),
    )

    # Remove exact duplicate records
    df = df.dropDuplicates()

    # Validate required identifiers and date
    validate_required_columns(
        df,
        ["event_id", "customer_id", "activity_date"],
        "daily_activity",
    )

    # Validate event ID uniqueness
    validate_unique_key(
        df,
        "event_id",
        "daily_activity",
    )

    logger.info("Daily activity transformation completed.")

    return df


# --------------------------------------------------
# Referential integrity validation
# --------------------------------------------------


def validate_customer_references(
    profiles_df: DataFrame,
    activity_df: DataFrame,
) -> None:
    """Ensure every activity references an existing customer."""

    orphan_records = activity_df.select("customer_id").join(
        profiles_df.select("customer_id"),
        on="customer_id",
        how="left_anti",
    )

    if orphan_records.limit(1).count() > 0:
        raise ValueError(
            "Daily activity contains customer IDs "
            "that do not exist in customer profiles."
        )

    logger.info("Customer references validation passed.")


# --------------------------------------------------
# Main transformation
# --------------------------------------------------


def transform(spark: SparkSession) -> dict[str, int]:

    profiles_df = transform_customer_profiles(spark)
    activity_df = transform_daily_activity(spark)

    validate_customer_references(
        profiles_df,
        activity_df,
    )

    silver_dir = settings.SILVER_DIR

    profiles_output = silver_dir / "customer_profiles"
    activity_output = silver_dir / "daily_activity"

    # Create Silver directory
    silver_dir.mkdir(parents=True, exist_ok=True)

    # Write customer profiles
    profiles_df.write.mode("overwrite").parquet(str(profiles_output))

    # Write daily activity
    activity_df.write.mode("overwrite").parquet(str(activity_output))

    summary = {
        "customer_profiles": profiles_df.count(),
        "daily_activity": activity_df.count(),
    }

    logger.info("Silver transformation completed: %s", summary)

    return summary


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    spark = SparkSession.builder.appName(  # type: ignore[reportAttributeAccessIssue]
        "Telecom-Churn-Silver-Transformation"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try:
        summary = transform(spark)
        logger.info("Transformation summary: %s", summary)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
