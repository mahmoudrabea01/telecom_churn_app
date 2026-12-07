import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import MetaData, Table
from sqlalchemy.dialects.postgresql import insert

from telecom_churn_app.core.config import settings
from telecom_churn_app.core.constants import RAW_SCHEMA
from telecom_churn_app.core.database import get_engine

logger = logging.getLogger(__name__)

BATCH_SIZE = 1000


def load_parquet_to_postgres(
    parquet_path: Path,
    table_name: str,
    primary_key: str,
) -> int:
    """Load Silver Parquet data using chunked PostgreSQL UPSERTs."""

    if not parquet_path.exists():
        raise FileNotFoundError(f"Silver dataset not found: {parquet_path}")

    df = pd.read_parquet(parquet_path)

    if df.empty:
        raise ValueError(f"Silver dataset is empty: {parquet_path}")

    if primary_key not in df.columns:
        raise ValueError(f"Missing primary key: {primary_key}")

    if df[primary_key].isna().any():
        raise ValueError(f"Null values in primary key: {primary_key}")

    if df[primary_key].duplicated().any():
        raise ValueError(f"Duplicate values in primary key: {primary_key}")

    engine = get_engine()

    metadata = MetaData()
    table = Table(
        table_name,
        metadata,
        schema=RAW_SCHEMA,
        autoload_with=engine,
    )

    base_statement = insert(table)

    update_columns = {
        column.name: getattr(base_statement.excluded, column.name)
        for column in table.columns
        if column.name != primary_key
    }

    statement = base_statement.on_conflict_do_update(
        index_elements=[table.c[primary_key]],
        set_=update_columns,
    )

    total_rows = len(df)

    with engine.begin() as connection:
        for start in range(0, total_rows, BATCH_SIZE):
            batch_df = df.iloc[start : start + BATCH_SIZE]

            records = (
                batch_df.astype(object)
                .where(pd.notna(batch_df), None)
                .to_dict(orient="records")
            )

            connection.execute(statement, records)  # type: ignore[arg-type]

            processed = min(start + len(records), total_rows)

            logger.info(
                "Upsert progress for %s: %s/%s rows",
                table_name,
                processed,
                total_rows,
            )

    logger.info(
        "Successfully upserted %s rows into %s.%s",
        total_rows,
        RAW_SCHEMA,
        table_name,
    )

    return total_rows


def load() -> dict[str, int]:
    """Load all Silver datasets into PostgreSQL."""

    profiles_count = load_parquet_to_postgres(
        parquet_path=settings.SILVER_DIR / "customer_profiles",
        table_name="customers",
        primary_key="customer_id",
    )

    activity_count = load_parquet_to_postgres(
        parquet_path=settings.SILVER_DIR / "daily_activity",
        table_name="daily_activity",
        primary_key="event_id",
    )

    summary = {
        "customers": profiles_count,
        "daily_activity": activity_count,
    }

    logger.info("Loading completed: %s", summary)

    return summary


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    summary = load()
    logger.info("Loading summary: %s", summary)


if __name__ == "__main__":
    main()
