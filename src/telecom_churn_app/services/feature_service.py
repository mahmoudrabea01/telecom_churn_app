"""Service for preparing customer features for churn prediction."""

from typing import Any

import pandas as pd

from telecom_churn_app.ml.dataset import FEATURE_COLUMNS
from telecom_churn_app.repositories.feature_repository import FeatureRepository


class FeatureService:
    """Retrieve and prepare customer features for model inference."""

    def __init__(
        self,
        feature_repository: FeatureRepository | None = None,
    ) -> None:
        self.feature_repository = (
            feature_repository
            if feature_repository is not None
            else FeatureRepository()
        )

    def get_customer_features(
        self,
        customer_id: int,
    ) -> dict[str, Any]:
        """Retrieve one customer's updated model features."""

        if customer_id <= 0:
            raise ValueError("Customer ID must be greater than zero.")

        features = self.feature_repository.get_customer_features(customer_id)

        if features is None:
            raise ValueError(
                f"No historical ML dataset found for customer {customer_id}."
            )

        missing_features = [
            column for column in FEATURE_COLUMNS if column not in features
        ]

        if missing_features:
            raise ValueError(
                f"Customer features are missing required columns: "
                f"{missing_features}"
            )

        if features["activity_days"] <= 0:
            raise ValueError(f"Customer {customer_id} has no recorded activity.")

        return {
            "customer_id": customer_id,
            **{column: features[column] for column in FEATURE_COLUMNS},
        }

    def get_customers_features(
        self,
        customer_ids: list[int],
    ) -> pd.DataFrame:
        """Retrieve updated features for multiple customers."""

        if not customer_ids:
            raise ValueError("Customer IDs cannot be empty.")

        if len(customer_ids) != len(set(customer_ids)):
            raise ValueError("Duplicate customer IDs are not allowed.")

        customers = [
            self.get_customer_features(customer_id) for customer_id in customer_ids
        ]

        return pd.DataFrame(
            customers,
            columns=["customer_id", *FEATURE_COLUMNS],
        )
