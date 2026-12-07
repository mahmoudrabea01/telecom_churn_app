"""
Tests for the PySpark batch transformation stage.

Validates:
- Customer profile CSV loading and schema application.
- Categorical value trimming and exact duplicate removal.
- Required customer ID and unique customer ID validation.
- Daily activity loading, event ID trimming, and duplicate removal.
- Required activity identifiers and unique event ID validation.
- Customer referential integrity.
- Silver Parquet output and transformation summary.

Create or update these tests whenever pipelines/batch/transform.py changes.
Run inside the Spark Docker environment with:
pytest tests/ingest/test_transform.py -v
"""

import pytest
from pyspark.sql import SparkSession

from telecom_churn_app.pipelines.batch import transform as transform_module


@pytest.fixture(scope="session")
def spark():
    """Create a local Spark session for transformation tests."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("Telecom-Churn-Transformation-Tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def bronze_and_silver_dirs(tmp_path, monkeypatch):
    """Provide isolated Bronze and Silver directories."""
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"

    bronze_dir.mkdir()

    monkeypatch.setattr(
        transform_module.settings,
        "BRONZE_DIR",
        bronze_dir,
    )
    monkeypatch.setattr(
        transform_module.settings,
        "SILVER_DIR",
        silver_dir,
    )

    return bronze_dir, silver_dir


def write_profiles(bronze_dir, content):
    """Write a customer profile CSV."""
    (bronze_dir / "customer_profiles.csv").write_text(
        content,
        encoding="utf-8",
    )


def write_activity(bronze_dir, content):
    """Write a daily activity CSV."""
    (bronze_dir / "activity_2026-11-20.csv").write_text(
        content,
        encoding="utf-8",
    )


# --------------------------------------------------
# Customer profiles tests
# --------------------------------------------------


def test_transform_customer_profiles_trims_and_removes_duplicates(
    spark,
    bronze_and_silver_dirs,
):
    """Categorical values are trimmed and exact duplicates removed."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_profiles(
        bronze_dir,
        (
            "customer_id,age,region,plan_type,contract_type,"
            "tenure_months,monthly_fee,autopay,churned\n"
            "1,25, Cairo , Plus , Annual ,12,100.0,1,0\n"
            "1,25, Cairo , Plus , Annual ,12,100.0,1,0\n"
        ),
    )

    df = transform_module.transform_customer_profiles(spark)

    assert df.count() == 1

    row = df.first()

    assert row["region"] == "Cairo"
    assert row["plan_type"] == "Plus"
    assert row["contract_type"] == "Annual"


def test_transform_customer_profiles_rejects_null_customer_id(
    spark,
    bronze_and_silver_dirs,
):
    """Customer profiles cannot contain a null customer ID."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_profiles(
        bronze_dir,
        (
            "customer_id,age,region,plan_type,contract_type,"
            "tenure_months,monthly_fee,autopay,churned\n"
            ",25,Cairo,Plus,Annual,12,100.0,1,0\n"
        ),
    )

    with pytest.raises(
        ValueError,
        match="customer_profiles: Null values found in customer_id",
    ):
        transform_module.transform_customer_profiles(spark)


def test_transform_customer_profiles_rejects_duplicate_customer_ids(
    spark,
    bronze_and_silver_dirs,
):
    """Different profile records cannot share the same customer ID."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_profiles(
        bronze_dir,
        (
            "customer_id,age,region,plan_type,contract_type,"
            "tenure_months,monthly_fee,autopay,churned\n"
            "1,25,Cairo,Plus,Annual,12,100.0,1,0\n"
            "1,30,Alex,Basic,Monthly,8,80.0,0,1\n"
        ),
    )

    with pytest.raises(
        ValueError,
        match="customer_profiles: Duplicate values found in customer_id",
    ):
        transform_module.transform_customer_profiles(spark)


def test_transform_customer_profiles_rejects_missing_file(
    spark,
    bronze_and_silver_dirs,
):
    """Missing customer profile CSV raises FileNotFoundError."""
    with pytest.raises(
        FileNotFoundError,
        match="Customer profiles file not found",
    ):
        transform_module.transform_customer_profiles(spark)


# --------------------------------------------------
# Daily activity tests
# --------------------------------------------------


def test_transform_daily_activity_trims_and_removes_duplicates(
    spark,
    bronze_and_silver_dirs,
):
    """Activity event IDs are trimmed and exact duplicates removed."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_activity(
        bronze_dir,
        (
            "event_id,customer_id,activity_date,usage_minutes,"
            "data_gb,support_call,late_payment\n"
            " event-1 ,1,2026-11-20,100.0,5.0,0,0\n"
            " event-1 ,1,2026-11-20,100.0,5.0,0,0\n"
        ),
    )

    df = transform_module.transform_daily_activity(spark)

    assert df.count() == 1
    assert df.first()["event_id"] == "event-1"


def test_transform_daily_activity_rejects_null_required_fields(
    spark,
    bronze_and_silver_dirs,
):
    """Activity event ID, customer ID, and activity date are required."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_activity(
        bronze_dir,
        (
            "event_id,customer_id,activity_date,usage_minutes,"
            "data_gb,support_call,late_payment\n"
            "event-1,1,,100.0,5.0,0,0\n"
        ),
    )

    with pytest.raises(
        ValueError,
        match="daily_activity: Null values found in activity_date",
    ):
        transform_module.transform_daily_activity(spark)


def test_transform_daily_activity_rejects_duplicate_event_ids(
    spark,
    bronze_and_silver_dirs,
):
    """Different activity records cannot share the same event ID."""
    bronze_dir, _ = bronze_and_silver_dirs

    write_activity(
        bronze_dir,
        (
            "event_id,customer_id,activity_date,usage_minutes,"
            "data_gb,support_call,late_payment\n"
            "event-1,1,2026-11-20,100.0,5.0,0,0\n"
            "event-1,1,2026-11-20,200.0,8.0,0,0\n"
        ),
    )

    with pytest.raises(
        ValueError,
        match="daily_activity: Duplicate values found in event_id",
    ):
        transform_module.transform_daily_activity(spark)


def test_transform_daily_activity_rejects_missing_files(
    spark,
    bronze_and_silver_dirs,
):
    """Missing activity CSV files raise FileNotFoundError."""
    with pytest.raises(
        FileNotFoundError,
        match="No activity CSV files found in Bronze",
    ):
        transform_module.transform_daily_activity(spark)


# --------------------------------------------------
# Referential integrity tests
# --------------------------------------------------


def test_validate_customer_references_accepts_valid_customers(spark):
    """All activity customer IDs exist in the profiles dataset."""
    profiles_df = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"],
    )

    activity_df = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"],
    )

    transform_module.validate_customer_references(
        profiles_df,
        activity_df,
    )


def test_validate_customer_references_rejects_orphan_records(spark):
    """Activity referencing an unknown customer is rejected."""
    profiles_df = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"],
    )

    activity_df = spark.createDataFrame(
        [(1,), (3,)],
        ["customer_id"],
    )

    with pytest.raises(
        ValueError,
        match="Daily activity contains customer IDs",
    ):
        transform_module.validate_customer_references(
            profiles_df,
            activity_df,
        )


# --------------------------------------------------
# Complete transformation test
# --------------------------------------------------


def test_transform_writes_silver_parquet_and_returns_summary(
    spark,
    bronze_and_silver_dirs,
):
    """Complete transformation writes both Silver datasets."""
    bronze_dir, silver_dir = bronze_and_silver_dirs

    write_profiles(
        bronze_dir,
        (
            "customer_id,age,region,plan_type,contract_type,"
            "tenure_months,monthly_fee,autopay,churned\n"
            "1,25,Cairo,Plus,Annual,12,100.0,1,0\n"
            "2,30,Alex,Basic,Monthly,8,80.0,0,1\n"
        ),
    )

    write_activity(
        bronze_dir,
        (
            "event_id,customer_id,activity_date,usage_minutes,"
            "data_gb,support_call,late_payment\n"
            "event-1,1,2026-11-20,100.0,5.0,0,0\n"
            "event-2,2,2026-11-20,200.0,8.0,1,0\n"
        ),
    )

    summary = transform_module.transform(spark)

    assert summary == {
        "customer_profiles": 2,
        "daily_activity": 2,
    }

    profiles_output = silver_dir / "customer_profiles"
    activity_output = silver_dir / "daily_activity"

    assert profiles_output.is_dir()
    assert activity_output.is_dir()

    profiles_df = spark.read.parquet(str(profiles_output))
    activity_df = spark.read.parquet(str(activity_output))

    assert profiles_df.count() == 2
    assert activity_df.count() == 2
