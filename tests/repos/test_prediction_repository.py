"""
Test purpose:
    Verify prediction persistence, retrieval, upsert behavior, and input validation.

When to create:
    When implementing or modifying PredictionRepository.

When to run:
    - After modifying prediction_repository.py.
    - After changing serving.predictions.
    - After changing prediction persistence or retrieval logic.
    - Before testing ScoringService and API integration.

Related application files:
    src/telecom_churn_app/repositories/prediction_repository.py
    src/telecom_churn_app/services/scoring_service.py
    infra/create_schema.sql
"""

import pandas as pd
import pytest
from sqlalchemy.engine import Engine

from telecom_churn_app.repositories.prediction_repository import (
    PredictionRepository,
)


@pytest.fixture
def repository(test_engine: Engine) -> PredictionRepository:
    """Create a repository connected to the isolated test database."""

    return PredictionRepository(engine=test_engine)


def test_save_and_get_single_prediction(
    repository: PredictionRepository,
    prediction_customer_ids: tuple[int, int],
) -> None:
    customer_id = prediction_customer_ids[0]

    prediction = {
        "customer_id": customer_id,
        "churn_probability": 0.85,
        "risk_level": "High",
        "model_version": "test-model-v1",
    }

    repository.save_prediction(prediction)

    result = repository.get_prediction(customer_id)

    assert result is not None
    assert result["customer_id"] == customer_id
    assert float(result["churn_probability"]) == pytest.approx(0.85)
    assert result["risk_level"] == "High"
    assert result["model_version"] == "test-model-v1"


def test_save_multiple_predictions(
    repository: PredictionRepository,
    prediction_customer_ids: tuple[int, int],
) -> None:
    first_id, second_id = prediction_customer_ids

    predictions = pd.DataFrame(
        [
            {
                "customer_id": first_id,
                "churn_probability": 0.25,
                "risk_level": "Low",
                "model_version": "test-model-v1",
            },
            {
                "customer_id": second_id,
                "churn_probability": 0.65,
                "risk_level": "Medium",
                "model_version": "test-model-v1",
            },
        ]
    )

    saved_count = repository.save_predictions(predictions)

    assert saved_count == 2
    assert repository.get_prediction(first_id) is not None
    assert repository.get_prediction(second_id) is not None


def test_upsert_updates_existing_prediction(
    repository: PredictionRepository,
    prediction_customer_ids: tuple[int, int],
) -> None:
    customer_id = prediction_customer_ids[0]

    original = {
        "customer_id": customer_id,
        "churn_probability": 0.25,
        "risk_level": "Low",
        "model_version": "test-model-v1",
    }

    updated = {
        "customer_id": customer_id,
        "churn_probability": 0.90,
        "risk_level": "High",
        "model_version": "test-model-v2",
    }

    repository.save_prediction(original)
    repository.save_prediction(updated)

    result = repository.get_prediction(customer_id)

    assert result is not None
    assert float(result["churn_probability"]) == pytest.approx(0.90)
    assert result["risk_level"] == "High"
    assert result["model_version"] == "test-model-v2"


def test_empty_dataframe_returns_zero(
    repository: PredictionRepository,
) -> None:
    result = repository.save_predictions(pd.DataFrame())

    assert result == 0


def test_missing_columns_raise_error(
    repository: PredictionRepository,
) -> None:
    predictions = pd.DataFrame(
        [
            {
                "customer_id": 999991,
                "churn_probability": 0.5,
            }
        ]
    )

    with pytest.raises(ValueError, match="Missing prediction columns"):
        repository.save_predictions(predictions)


def test_null_customer_id_raises_error(
    repository: PredictionRepository,
) -> None:
    predictions = pd.DataFrame(
        [
            {
                "customer_id": None,
                "churn_probability": 0.5,
                "risk_level": "Medium",
                "model_version": "test-model-v1",
            }
        ]
    )

    with pytest.raises(ValueError, match="Customer IDs cannot contain null"):
        repository.save_predictions(predictions)


def test_duplicate_customer_ids_raise_error(
    repository: PredictionRepository,
) -> None:
    predictions = pd.DataFrame(
        [
            {
                "customer_id": 999991,
                "churn_probability": 0.5,
                "risk_level": "Medium",
                "model_version": "test-model-v1",
            },
            {
                "customer_id": 999991,
                "churn_probability": 0.7,
                "risk_level": "High",
                "model_version": "test-model-v1",
            },
        ]
    )

    with pytest.raises(ValueError, match="Duplicate customer IDs"):
        repository.save_predictions(predictions)


def test_get_unknown_customer_returns_none(
    repository: PredictionRepository,
) -> None:
    result = repository.get_prediction(999999999)

    assert result is None


def test_get_predictions_respects_limit(
    repository: PredictionRepository,
    prediction_customer_ids: tuple[int, int],
) -> None:
    first_id, second_id = prediction_customer_ids

    predictions = pd.DataFrame(
        [
            {
                "customer_id": first_id,
                "churn_probability": 0.25,
                "risk_level": "Low",
                "model_version": "test-model-v1",
            },
            {
                "customer_id": second_id,
                "churn_probability": 0.75,
                "risk_level": "High",
                "model_version": "test-model-v1",
            },
        ]
    )

    repository.save_predictions(predictions)

    results = repository.get_predictions(limit=1)

    assert len(results) == 1


def test_invalid_limit_raises_error(
    repository: PredictionRepository,
) -> None:
    with pytest.raises(ValueError, match="Limit must be greater than zero"):
        repository.get_predictions(limit=0)
