"""
Tests for the batch loading stage.

Validates:
- Silver Parquet file existence and content.
- Empty dataset and primary-key validation.
- PostgreSQL UPSERT behavior.
- Updating existing records.
- Chunked loading for datasets larger than BATCH_SIZE.
- Loading both customer profiles and daily activity datasets.

Create or update these tests whenever pipelines/batch/load.py changes.
Run with:
uv run pytest tests/ingest/test_load.py -v

These tests require TELECOM_TEST_DATABASE_URL to point to a
dedicated PostgreSQL test database whose name ends with '_test'.
"""

import pandas as pd
import pytest

from sqlalchemy import Column, Integer, MetaData, String, Table, select

from telecom_churn_app.core.constants import RAW_SCHEMA
from telecom_churn_app.pipelines.batch import load as load_module


@pytest.fixture
def load_test_table(test_engine, monkeypatch):
    """Create an isolated PostgreSQL table for loader integration tests."""
    monkeypatch.setattr(load_module, "get_engine", lambda: test_engine)

    metadata = MetaData()

    table = Table(
        "test_load_records",
        metadata,
        Column("customer_id", Integer, primary_key=True),
        Column("name", String(100)),
        Column("monthly_fee", Integer),
        schema=RAW_SCHEMA,
    )

    table.drop(test_engine, checkfirst=True)
    table.create(test_engine)

    yield table

    table.drop(test_engine, checkfirst=True)


def write_parquet(df, path):
    """Write a Pandas DataFrame to a Parquet dataset."""
    df.to_parquet(path, index=False)
    return path


# --------------------------------------------------
# Validation tests
# --------------------------------------------------


def test_load_rejects_missing_parquet_file(tmp_path):
    """Missing Silver dataset raises FileNotFoundError."""
    missing_path = tmp_path / "missing_dataset"

    with pytest.raises(
        FileNotFoundError,
        match="Silver dataset not found",
    ):
        load_module.load_parquet_to_postgres(
            missing_path,
            "test_load_records",
            "customer_id",
        )


def test_load_rejects_empty_dataset(tmp_path):
    """An empty Parquet dataset is rejected."""
    parquet_path = write_parquet(
        pd.DataFrame(columns=["customer_id", "name", "monthly_fee"]),
        tmp_path / "empty_dataset",
    )

    with pytest.raises(
        ValueError,
        match="Silver dataset is empty",
    ):
        load_module.load_parquet_to_postgres(
            parquet_path,
            "test_load_records",
            "customer_id",
        )


def test_load_rejects_missing_primary_key(tmp_path):
    """A dataset without the configured primary key is rejected."""
    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "name": ["Customer A"],
                "monthly_fee": [100],
            }
        ),
        tmp_path / "missing_key",
    )

    with pytest.raises(
        ValueError,
        match="Missing primary key: customer_id",
    ):
        load_module.load_parquet_to_postgres(
            parquet_path,
            "test_load_records",
            "customer_id",
        )


def test_load_rejects_null_primary_key(tmp_path):
    """Null primary-key values are rejected."""
    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "customer_id": [None],
                "name": ["Customer A"],
                "monthly_fee": [100],
            }
        ),
        tmp_path / "null_key",
    )

    with pytest.raises(
        ValueError,
        match="Null values in primary key: customer_id",
    ):
        load_module.load_parquet_to_postgres(
            parquet_path,
            "test_load_records",
            "customer_id",
        )


def test_load_rejects_duplicate_primary_keys(tmp_path):
    """Duplicate primary-key values are rejected."""
    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "customer_id": [1, 1],
                "name": ["Customer A", "Customer B"],
                "monthly_fee": [100, 200],
            }
        ),
        tmp_path / "duplicate_keys",
    )

    with pytest.raises(
        ValueError,
        match="Duplicate values in primary key: customer_id",
    ):
        load_module.load_parquet_to_postgres(
            parquet_path,
            "test_load_records",
            "customer_id",
        )


# --------------------------------------------------
# PostgreSQL integration tests
# --------------------------------------------------


def test_load_inserts_records_into_postgres(
    tmp_path,
    load_test_table,
    test_engine,
):
    """Valid Parquet records are inserted into PostgreSQL."""
    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "customer_id": [1, 2],
                "name": ["Customer A", "Customer B"],
                "monthly_fee": [100, 200],
            }
        ),
        tmp_path / "valid_records",
    )

    count = load_module.load_parquet_to_postgres(
        parquet_path,
        "test_load_records",
        "customer_id",
    )

    with test_engine.connect() as connection:
        records = (
            connection.execute(
                select(load_test_table).order_by(load_test_table.c.customer_id)
            )
            .mappings()
            .all()
        )

    assert count == 2
    assert len(records) == 2
    assert records[0]["name"] == "Customer A"
    assert records[1]["monthly_fee"] == 200


def test_load_updates_existing_records(
    tmp_path,
    load_test_table,
    test_engine,
):
    """UPSERT updates existing records instead of duplicating them."""
    with test_engine.begin() as connection:
        connection.execute(
            load_test_table.insert(),
            {
                "customer_id": 1,
                "name": "Old Name",
                "monthly_fee": 100,
            },
        )

    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "customer_id": [1],
                "name": ["Updated Name"],
                "monthly_fee": [250],
            }
        ),
        tmp_path / "updated_records",
    )

    count = load_module.load_parquet_to_postgres(
        parquet_path,
        "test_load_records",
        "customer_id",
    )

    with test_engine.connect() as connection:
        records = connection.execute(select(load_test_table)).mappings().all()

    assert count == 1
    assert len(records) == 1
    assert records[0]["name"] == "Updated Name"
    assert records[0]["monthly_fee"] == 250


def test_load_processes_multiple_batches(
    tmp_path,
    load_test_table,
    test_engine,
):
    """Datasets larger than BATCH_SIZE are loaded in chunks."""
    total_records = load_module.BATCH_SIZE + 2

    parquet_path = write_parquet(
        pd.DataFrame(
            {
                "customer_id": range(1, total_records + 1),
                "name": [f"Customer {i}" for i in range(total_records)],
                "monthly_fee": [100] * total_records,
            }
        ),
        tmp_path / "large_dataset",
    )

    count = load_module.load_parquet_to_postgres(
        parquet_path,
        "test_load_records",
        "customer_id",
    )

    with test_engine.connect() as connection:
        database_count = connection.execute(select(load_test_table.c.customer_id)).all()

    assert count == total_records
    assert len(database_count) == total_records


# --------------------------------------------------
# Load orchestration test
# --------------------------------------------------


def test_load_orchestrates_both_datasets(
    monkeypatch,
    tmp_path,
):
    """Load invokes the loader with the correct datasets and keys."""
    silver_dir = tmp_path / "silver"

    monkeypatch.setattr(
        load_module.settings,
        "SILVER_DIR",
        silver_dir,
    )

    mock_loader = pytest.MonkeyPatch()

    calls = []

    def fake_load_parquet_to_postgres(
        parquet_path,
        table_name,
        primary_key,
    ):
        calls.append((parquet_path, table_name, primary_key))

        return 120 if table_name == "customers" else 500

    monkeypatch.setattr(
        load_module,
        "load_parquet_to_postgres",
        fake_load_parquet_to_postgres,
    )

    summary = load_module.load()

    assert summary == {
        "customers": 120,
        "daily_activity": 500,
    }

    assert calls == [
        (
            silver_dir / "customer_profiles",
            "customers",
            "customer_id",
        ),
        (
            silver_dir / "daily_activity",
            "daily_activity",
            "event_id",
        ),
    ]
