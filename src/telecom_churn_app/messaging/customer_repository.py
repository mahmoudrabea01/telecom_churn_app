import os
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

# Historical activity CSV directory
ACTIVITY_DATA_DIR = Path("data/source")

# Required columns from the historical activity CSVs
REQUIRED_ACTIVITY_COLUMNS = {
    "event_id",
    "customer_id",
    "activity_date",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
}


def create_db_engine() -> Engine:
    """
    Create a SQLAlchemy engine using environment variables.
    """

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER", "postgres"),
        password=os.environ["DB_PASSWORD"],
        host=os.getenv("DB_HOST", "postgres"),
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.getenv("DB_NAME", "DB_TELECOM"),
    )

    return create_engine(
        database_url,
        pool_pre_ping=True,
    )


def get_customer_ids(engine: Engine) -> list[int]:
    """
    Retrieve existing customer IDs from PostgreSQL.
    """

    query = text("""
        SELECT customer_id
        FROM raw.customers
        ORDER BY customer_id;
        """)

    with engine.connect() as connection:
        customer_ids = connection.execute(query).scalars().all()

    if not customer_ids:
        raise ValueError("No customers found in raw.customers.")

    return [int(customer_id) for customer_id in customer_ids]


def load_activity_records(
    data_dir: Path = ACTIVITY_DATA_DIR,
) -> list[dict[str, Any]]:
    """
    Load historical activity records from all activity CSV files.
    """

    activity_files = sorted(data_dir.glob("activity_*.csv"))

    if not activity_files:
        raise FileNotFoundError(f"No activity CSV files found in: {data_dir.resolve()}")

    dataframes = []

    for file_path in activity_files:
        df = pd.read_csv(file_path)

        missing_columns = REQUIRED_ACTIVITY_COLUMNS - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Missing columns in {file_path.name}: " f"{sorted(missing_columns)}"
            )

        dataframes.append(df)

    activity_df = pd.concat(
        dataframes,
        ignore_index=True,
    )

    if activity_df.empty:
        raise ValueError("Historical activity data is empty.")

    activity_df["customer_id"] = activity_df["customer_id"].astype(int)

    activity_df["activity_date"] = pd.to_datetime(
        activity_df["activity_date"],
        errors="raise",
    )

    return activity_df.to_dict(orient="records")


def get_customer_profiles(engine: Engine) -> list[dict[str, Any]]:
    """
    Retrieve existing customer profiles from PostgreSQL
    to use as references for generating new customers.
    """

    query = text("""
        SELECT
            age,
            region,
            plan_type,
            contract_type,
            monthly_fee,
            autopay
        FROM raw.customers;
        """)

    with engine.connect() as connection:
        profiles = connection.execute(query).mappings().all()

    if not profiles:
        raise ValueError("No existing customer profiles found.")

    return [dict(profile) for profile in profiles]


def insert_new_customer(
    engine: Engine,
    customer_profile: dict[str, Any],
) -> int:
    """
    Insert a new customer and return the generated customer ID.

    The table is locked during ID generation and insertion
    to prevent concurrent inserts from generating the same ID.
    """

    query = text("""
        INSERT INTO raw.customers (
            customer_id,
            age,
            region,
            plan_type,
            contract_type,
            tenure_months,
            monthly_fee,
            autopay,
            churned
        )
        SELECT
            COALESCE(MAX(customer_id), 0) + 1,
            :age,
            :region,
            :plan_type,
            :contract_type,
            :tenure_months,
            :monthly_fee,
            :autopay,
            :churned
        FROM raw.customers
        RETURNING customer_id;
        """)

    with engine.begin() as connection:
        connection.execute(text("LOCK TABLE raw.customers IN EXCLUSIVE MODE"))

        customer_id = connection.execute(
            query,
            customer_profile,
        ).scalar_one()

    return int(customer_id)
