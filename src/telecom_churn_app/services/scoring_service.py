"""Application service for customer churn scoring workflows."""

from typing import Any

import pandas as pd

from telecom_churn_app.repositories.prediction_repository import (
    PredictionRepository,
)
from telecom_churn_app.services.prediction_service import PredictionService


class ScoringService:
    """Coordinate customer scoring and prediction persistence."""

    def __init__(
        self,
        prediction_service: PredictionService | None = None,
        prediction_repository: PredictionRepository | None = None,
    ) -> None:
        """Initialize the scoring service."""

        self.prediction_service = (
            prediction_service
            if prediction_service is not None
            else PredictionService()
        )

        self.prediction_repository = (
            prediction_repository
            if prediction_repository is not None
            else PredictionRepository()
        )

    def score_customers(
        self,
        customers: pd.DataFrame,
    ) -> pd.DataFrame:
        """Generate and persist churn scores for multiple customers."""

        predictions = self.prediction_service.predict_batch(customers)

        results = self.prepare_scoring_results(predictions)

        self.prediction_repository.save_predictions(results)

        return results

    def score_customer(
        self,
        customer: dict[str, Any],
    ) -> dict[str, Any]:
        """Generate and persist a churn score for one customer."""

        prediction = self.prediction_service.predict_one(customer)

        result = self.prepare_single_scoring_result(prediction)

        self.prediction_repository.save_prediction(result)

        return result

    @staticmethod
    def prepare_scoring_results(
        predictions: pd.DataFrame,
    ) -> pd.DataFrame:
        """Prepare prediction results for persistence."""

        required_columns = (
            "customer_id",
            "churn_probability",
            "risk_level",
            "model_version",
        )

        missing_columns = set(required_columns) - set(predictions.columns)

        if missing_columns:
            raise ValueError(
                f"Prediction results are missing columns: " f"{sorted(missing_columns)}"
            )

        return predictions.loc[:, list(required_columns)].copy()

    @staticmethod
    def prepare_single_scoring_result(
        prediction: dict[str, Any],
    ) -> dict[str, Any]:
        """Prepare one prediction result for persistence."""

        required_fields = (
            "customer_id",
            "churn_probability",
            "risk_level",
            "model_version",
        )

        missing_fields = set(required_fields) - prediction.keys()

        if missing_fields:
            raise ValueError(
                f"Prediction result is missing fields: " f"{sorted(missing_fields)}"
            )

        return {field: prediction[field] for field in required_fields}
