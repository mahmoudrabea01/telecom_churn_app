"""Load and prepare the Gold customer churn dataset for ML."""

from dataclasses import dataclass

import pandas as pd
from sqlalchemy import text

from sqlalchemy.engine import Engine

from telecom_churn_app.ml.check_gold import (
    SCHEMA,
    TABLE,
    get_db_engine,
    run_gold_checks,
)

TARGET_COLUMN = "churned"
ID_COLUMN = "customer_id"

FEATURE_COLUMNS = [
    "age",
    "region",
    "plan_type",
    "contract_type",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "total_usage_minutes",
    "total_data_gb",
    "total_support_calls",
    "total_late_payments",
    "avg_usage_minutes",
    "avg_data_gb",
    "activity_days",
]


@dataclass
class PreparedDataset:
    """Container for the prepared ML dataset."""

    X: pd.DataFrame
    y: pd.Series
    customer_ids: pd.Series


def load_gold_dataset(engine: Engine) -> pd.DataFrame:
    """Load the Gold ML dataset from PostgreSQL."""

    query = text(f"SELECT * FROM {SCHEMA}.{TABLE}")

    with engine.connect() as connection:
        dataset = pd.read_sql_query(query, connection)

    return dataset


def prepare_dataset(dataset: pd.DataFrame) -> PreparedDataset:
    """Separate customer features, target, and identifiers."""

    required_columns = [
        ID_COLUMN,
        *FEATURE_COLUMNS,
        TARGET_COLUMN,
    ]

    missing_columns = [
        column for column in required_columns if column not in dataset.columns
    ]

    if missing_columns:
        raise ValueError(f"Dataset is missing required columns: {missing_columns}")

    if dataset.empty:
        raise ValueError("Cannot prepare an empty dataset.")

    customer_ids = dataset[ID_COLUMN].copy()

    X = dataset[FEATURE_COLUMNS].copy()

    y = dataset[TARGET_COLUMN].astype("int8").copy()

    return PreparedDataset(
        X=X,
        y=y,
        customer_ids=customer_ids,
    )


def get_training_dataset() -> PreparedDataset:
    """Validate, load, and prepare the Gold dataset."""

    report = run_gold_checks()

    if report.failed:
        errors = "\n".join(report.failed)

        raise RuntimeError(f"Gold dataset validation failed:\n{errors}")

    engine = get_db_engine()

    try:
        dataset = load_gold_dataset(engine)

        return prepare_dataset(dataset)

    finally:
        engine.dispose()
