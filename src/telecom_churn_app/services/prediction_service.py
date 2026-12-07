"""Application service for customer churn predictions."""

from typing import Any

import pandas as pd

from telecom_churn_app.ml.inference import load_model_artifact
from telecom_churn_app.ml.predict import (
    predict_customer,
    predict_customers,
)


class PredictionService:
    """Coordinate single-customer and batch prediction workflows."""

    def __init__(
        self,
        artifact: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the service and load the model artifact."""

        self.artifact = artifact if artifact is not None else load_model_artifact()

    def predict_one(
        self,
        customer: dict[str, Any],
    ) -> dict[str, Any]:
        """Generate a churn prediction for one customer."""

        return predict_customer(
            customer=customer,
            artifact=self.artifact,
        )

    def predict_batch(
        self,
        customers: pd.DataFrame,
    ) -> pd.DataFrame:
        """Generate churn predictions for multiple customers."""

        return predict_customers(
            customers=customers,
            artifact=self.artifact,
        )
