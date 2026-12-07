"""Prediction entry points for customer churn."""

from typing import Any

import pandas as pd

from telecom_churn_app.ml.inference import (
    load_model_artifact,
    predict_churn,
)


def predict_customers(
    customers: pd.DataFrame,
    artifact: dict[str, Any] | None = None,
) -> pd.DataFrame:
    """Generate churn predictions for multiple customers."""

    if artifact is None:
        artifact = load_model_artifact()

    return predict_churn(
        customers=customers,
        artifact=artifact,
    )


def predict_customer(
    customer: dict[str, Any],
    artifact: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate a churn prediction for a single customer."""

    customers = pd.DataFrame([customer])

    predictions = predict_customers(
        customers=customers,
        artifact=artifact,
    )

    if len(predictions) != 1:
        raise RuntimeError("Expected exactly one prediction for the incoming customer.")

    return {str(key): value for key, value in predictions.iloc[0].to_dict().items()}
