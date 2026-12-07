"""
Test purpose:
    Verify ScoringService orchestrates predictions, validates prediction
    outputs, and persists valid single and batch predictions.

When to create:
    When creating or modifying ScoringService tests.

When to run:
    - After modifying ScoringService.
    - After changing prediction result validation.
    - After changing repository persistence calls.
    - Before testing workers or API components that use ScoringService.

Related application files:
    src/telecom_churn_app/services/scoring_service.py
    src/telecom_churn_app/services/prediction_service.py
    src/telecom_churn_app/repositories/prediction_repository.py
"""

from unittest.mock import MagicMock

import pandas as pd
import pytest

from telecom_churn_app.services.scoring_service import ScoringService

REQUIRED_COLUMNS = [
    "customer_id",
    "churn_probability",
    "risk_level",
    "model_version",
]


@pytest.fixture
def prediction_service() -> MagicMock:
    """Provide a mocked PredictionService."""
    return MagicMock()


@pytest.fixture
def prediction_repository() -> MagicMock:
    """Provide a mocked PredictionRepository."""
    return MagicMock()


@pytest.fixture
def scoring_service(
    prediction_service: MagicMock,
    prediction_repository: MagicMock,
) -> ScoringService:
    """Create ScoringService with mocked dependencies."""
    return ScoringService(
        prediction_service=prediction_service,
        prediction_repository=prediction_repository,
    )


def test_score_customer(
    scoring_service: ScoringService,
    prediction_service: MagicMock,
    prediction_repository: MagicMock,
) -> None:
    """Verify single prediction is generated, saved, and returned."""

    customer = {
        "customer_id": 73,
        "age": 30,
    }

    expected_prediction = {
        "customer_id": 73,
        "churn_probability": 0.75,
        "risk_level": "High",
        "model_version": "test-model",
    }

    prediction_service.predict_one.return_value = expected_prediction

    result = scoring_service.score_customer(customer)

    prediction_service.predict_one.assert_called_once_with(customer)
    prediction_repository.save_prediction.assert_called_once_with(expected_prediction)

    assert result == expected_prediction


def test_score_customers(
    scoring_service: ScoringService,
    prediction_service: MagicMock,
    prediction_repository: MagicMock,
) -> None:
    """Verify batch predictions are generated, saved, and returned."""

    customers = pd.DataFrame(
        [
            {"customer_id": 73, "age": 30},
            {"customer_id": 74, "age": 40},
        ]
    )

    expected_predictions = pd.DataFrame(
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

    prediction_service.predict_batch.return_value = expected_predictions

    result = scoring_service.score_customers(customers)

    prediction_service.predict_batch.assert_called_once_with(customers)
    prediction_repository.save_predictions.assert_called_once()

    saved_predictions = prediction_repository.save_predictions.call_args.args[0]

    pd.testing.assert_frame_equal(saved_predictions, expected_predictions)
    pd.testing.assert_frame_equal(result, expected_predictions)


def test_score_customer_rejects_missing_fields(
    scoring_service: ScoringService,
    prediction_service: MagicMock,
    prediction_repository: MagicMock,
) -> None:
    """Verify invalid single prediction output raises ValueError."""

    customer = {"customer_id": 73}

    prediction_service.predict_one.return_value = {
        "customer_id": 73,
        "churn_probability": 0.75,
    }

    with pytest.raises(
        ValueError,
        match="Prediction result is missing fields",
    ):
        scoring_service.score_customer(customer)

    prediction_repository.save_prediction.assert_not_called()


def test_score_customers_rejects_missing_columns(
    scoring_service: ScoringService,
    prediction_service: MagicMock,
    prediction_repository: MagicMock,
) -> None:
    """Verify invalid batch prediction output raises ValueError."""

    customers = pd.DataFrame([{"customer_id": 73, "age": 30}])

    prediction_service.predict_batch.return_value = pd.DataFrame(
        [
            {
                "customer_id": 73,
                "churn_probability": 0.75,
            }
        ]
    )

    with pytest.raises(
        ValueError,
        match="Prediction results are missing columns",
    ):
        scoring_service.score_customers(customers)

    prediction_repository.save_predictions.assert_not_called()


def test_score_customers_returns_only_required_columns(
    scoring_service: ScoringService,
    prediction_service: MagicMock,
) -> None:
    """Verify extra prediction columns are excluded from scoring results."""

    customers = pd.DataFrame([{"customer_id": 73, "age": 30}])

    prediction_service.predict_batch.return_value = pd.DataFrame(
        [
            {
                "customer_id": 73,
                "churn_probability": 0.75,
                "risk_level": "High",
                "model_version": "test-model",
                "predicted_churn": 1,
            }
        ]
    )

    result = scoring_service.score_customers(customers)

    assert result.columns.tolist() == REQUIRED_COLUMNS
