"""
Test purpose:
    Verify PredictionService loads or accepts a model artifact and
    correctly delegates single and batch predictions.

When to create:
    When creating or modifying PredictionService tests.

When to run:
    - After modifying PredictionService.
    - After changing model artifact loading.
    - After changing single or batch prediction delegation.

Related application files:
    src/telecom_churn_app/services/prediction_service.py
    src/telecom_churn_app/ml/inference.py
    src/telecom_churn_app/ml/
"""

from unittest.mock import patch

import pandas as pd

import pytest

from telecom_churn_app.services.prediction_service import PredictionService


@pytest.fixture
def model_artifact() -> dict:
    """Provide a mock model artifact."""
    return {
        "model": object(),
        "preprocessor": object(),
        "model_version": "test-model",
    }


def test_injected_artifact_is_used(model_artifact: dict) -> None:
    """Verify an injected artifact is used without loading another one."""

    with patch(
        "telecom_churn_app.services.prediction_service.load_model_artifact"
    ) as mock_loader:
        service = PredictionService(artifact=model_artifact)

    mock_loader.assert_not_called()
    assert service.artifact is model_artifact


def test_model_artifact_is_loaded_when_not_injected() -> None:
    """Verify the model artifact is loaded when none is provided."""

    expected_artifact = {"model": object()}

    with patch(
        "telecom_churn_app.services.prediction_service.load_model_artifact",
        return_value=expected_artifact,
    ) as mock_loader:
        service = PredictionService()

    mock_loader.assert_called_once_with()
    assert service.artifact is expected_artifact


def test_predict_one_delegates_to_inference(
    model_artifact: dict,
) -> None:
    """Verify single prediction delegates to predict_customer."""

    customer = {"customer_id": 73, "age": 30}
    expected_result = {
        "customer_id": 73,
        "churn_probability": 0.75,
        "risk_level": "High",
        "model_version": "test-model",
    }

    service = PredictionService(artifact=model_artifact)

    with patch(
        "telecom_churn_app.services.prediction_service.predict_customer",
        return_value=expected_result,
    ) as mock_predict:
        result = service.predict_one(customer)

    mock_predict.assert_called_once_with(
        customer=customer,
        artifact=model_artifact,
    )
    assert result == expected_result


def test_predict_batch_delegates_to_inference(
    model_artifact: dict,
) -> None:
    """Verify batch prediction delegates to predict_customers."""

    customers = pd.DataFrame(
        [
            {"customer_id": 73, "age": 30},
            {"customer_id": 74, "age": 40},
        ]
    )

    expected_result = pd.DataFrame(
        [
            {
                "customer_id": 73,
                "churn_probability": 0.75,
                "risk_level": "High",
                "model_version": "test-model",
            },
            {
                "customer_id": 74,
                "churn_probability": 0.20,
                "risk_level": "Low",
                "model_version": "test-model",
            },
        ]
    )

    service = PredictionService(artifact=model_artifact)

    with patch(
        "telecom_churn_app.services.prediction_service.predict_customers",
        return_value=expected_result,
    ) as mock_predict:
        result = service.predict_batch(customers)

    mock_predict.assert_called_once_with(
        customers=customers,
        artifact=model_artifact,
    )
    pd.testing.assert_frame_equal(result, expected_result)
