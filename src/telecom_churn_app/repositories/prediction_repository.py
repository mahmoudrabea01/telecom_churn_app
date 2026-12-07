"""Repository for storing and retrieving customer churn predictions."""

from typing import Any

import pandas as pd
from sqlalchemy import MetaData, Table, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from telecom_churn_app.core.database import get_engine


class PredictionRepository:
    """Handle persistence of customer churn predictions."""

    SCHEMA = "serving"
    TABLE = "predictions"

    REQUIRED_COLUMNS = (
        "customer_id",
        "churn_probability",
        "risk_level",
        "model_version",
    )

    def __init__(self, engine: Engine | None = None) -> None:
        self.engine = engine if engine is not None else get_engine()

        metadata = MetaData()

        self.table = Table(
            self.TABLE,
            metadata,
            schema=self.SCHEMA,
            autoload_with=self.engine,
        )

    def save_predictions(self, predictions: pd.DataFrame) -> int:
        """Insert or update multiple customer predictions."""

        if predictions.empty:
            return 0

        missing_columns = set(self.REQUIRED_COLUMNS) - set(predictions.columns)

        if missing_columns:
            raise ValueError(f"Missing prediction columns: {sorted(missing_columns)}")

        data = predictions.loc[:, self.REQUIRED_COLUMNS].copy()

        if data["customer_id"].isna().any():
            raise ValueError("Customer IDs cannot contain null values.")

        if data["customer_id"].duplicated().any():
            raise ValueError("Duplicate customer IDs found in predictions.")

        records = (
            data.astype(object)
            .where(pd.notna(data), None)  # type: ignore[call-overload]
            .to_dict(orient="records")
        )

        statement = insert(self.table).values(records)

        update_columns = {
            "churn_probability": statement.excluded.churn_probability,
            "risk_level": statement.excluded.risk_level,
            "model_version": statement.excluded.model_version,
            "updated_at": func.now(),
        }

        statement = statement.on_conflict_do_update(
            index_elements=[self.table.c.customer_id],
            set_=update_columns,
        )

        with self.engine.begin() as connection:
            connection.execute(statement)

        return len(records)

    def save_prediction(self, prediction: dict[str, Any]) -> None:
        """Insert or update one customer's prediction."""

        predictions = pd.DataFrame([prediction])
        self.save_predictions(predictions)

    def get_prediction(
        self,
        customer_id: int,
    ) -> dict[str, Any] | None:
        """Retrieve the latest prediction for one customer."""

        statement = select(self.table).where(self.table.c.customer_id == customer_id)

        with self.engine.connect() as connection:
            result = connection.execute(statement).mappings().first()

        return dict(result) if result is not None else None

    def get_predictions(
        self,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        """Retrieve the latest predictions, newest first."""

        if limit <= 0:
            raise ValueError("Limit must be greater than zero.")

        statement = (
            select(self.table).order_by(self.table.c.updated_at.desc()).limit(limit)
        )

        with self.engine.connect() as connection:
            results = connection.execute(statement).mappings().all()

        return [dict(row) for row in results]
