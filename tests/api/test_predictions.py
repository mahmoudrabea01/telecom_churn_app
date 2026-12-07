"""
Test purpose:
    Verify the FastAPI prediction endpoints, including scoring,
    retrieving predictions, request validation, and error handling.

When to create:
    When creating or modifying prediction API routes or schemas.

When to run:
    - After modifying predictions.py.
    - After modifying prediction schemas.
    - After modifying API dependency injection.
    - During API integration testing.

Related application files:
    src/telecom_churn_app/api/routes/predictions.py
    src/telecom_churn_app/api/schemas/prediction.py
    src/telecom_churn_app/api/dependencies.py
    src/telecom_churn_app/services/scoring_service.py
    src/telecom_churn_app/repositories/prediction_repository.py
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from telecom_churn_app.api.dependencies import (
    get_prediction_repository,
    get_scoring_service,
)
from telecom_churn_app.api.main import app


@pytest.fixture
def api_dependencies():
    """Provide mocked API dependencies and restore overrides after each test."""

    scoring_service = MagicMock()
    prediction_repository = MagicMock()

    app.dependency_overrides[get_scoring_service] = lambda: scoring_service
    app.dependency_overrides[get_prediction_repository] = lambda: prediction_repository

    try:
        with TestClient(app) as client:
            yield client, scoring_service, prediction_repository
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def customer_payload() -> dict:
    """Provide valid customer features for prediction requests."""

    return {
        "customer_id": 73,
        "age": 35,
        "region": "Cairo",
        "plan_type": "Premium",
        "contract_type": "Annual",
        "tenure_months": 24,
        "monthly_fee": 350.0,
        "autopay": 1,
        "total_usage_minutes": 1200.0,
        "total_data_gb": 45.0,
        "total_support_calls": 2,
        "total_late_payments": 1,
        "avg_usage_minutes": 40.0,
        "avg_data_gb": 1.5,
        "activity_days": 30,
    }


@pytest.fixture
def prediction_result() -> dict:
    """Provide a valid prediction response."""

    return {
        "customer_id": 73,
        "churn_probability": 0.82,
        "risk_level": "High",
        "model_version": "1.0.0",
    }


@pytest.fixture
def prediction_record(prediction_result: dict) -> dict:
    """Provide a stored prediction record."""

    return {
        **prediction_result,
        "updated_at": datetime.now(timezone.utc),
    }


def test_score_customer(
    api_dependencies,
    customer_payload: dict,
    prediction_result: dict,
) -> None:
    """Verify single-customer scoring delegates to ScoringService."""

    client, scoring_service, _ = api_dependencies
    scoring_service.score_customer.return_value = prediction_result

    response = client.post(
        "/predictions/score",
        json=customer_payload,
    )

    assert response.status_code == 200
    assert response.json() == prediction_result

    scoring_service.score_customer.assert_called_once_with(customer=customer_payload)


def test_score_batch(
    api_dependencies,
    customer_payload: dict,
    prediction_result: dict,
) -> None:
    """Verify batch scoring delegates to ScoringService."""

    client, scoring_service, _ = api_dependencies

    second_customer = {
        **customer_payload,
        "customer_id": 74,
    }

    batch_results = pd.DataFrame(
        [
            prediction_result,
            {
                **prediction_result,
                "customer_id": 74,
            },
        ]
    )

    scoring_service.score_customers.return_value = batch_results

    response = client.post(
        "/predictions/score/batch",
        json={
            "customers": [customer_payload, second_customer],
        },
    )

    assert response.status_code == 200

    response_data = response.json()

    assert response_data["total_predictions"] == 2
    assert len(response_data["predictions"]) == 2
    assert response_data["predictions"][0]["customer_id"] == 73
    assert response_data["predictions"][1]["customer_id"] == 74

    scoring_service.score_customers.assert_called_once()

    submitted_data = scoring_service.score_customers.call_args.args[0]

    assert isinstance(submitted_data, pd.DataFrame)
    assert submitted_data["customer_id"].tolist() == [73, 74]


def test_get_customer_prediction(
    api_dependencies,
    prediction_record: dict,
) -> None:
    """Verify retrieving a customer's saved prediction."""

    client, _, prediction_repository = api_dependencies

    prediction_repository.get_prediction.return_value = prediction_record

    response = client.get("/predictions/73")

    assert response.status_code == 200
    assert response.json()["customer_id"] == 73
    assert response.json()["risk_level"] == "High"

    prediction_repository.get_prediction.assert_called_once_with(73)


def test_get_unknown_customer_prediction(
    api_dependencies,
) -> None:
    """Verify an unknown customer returns HTTP 404."""

    client, _, prediction_repository = api_dependencies

    prediction_repository.get_prediction.return_value = None

    response = client.get("/predictions/999999")

    assert response.status_code == 404
    assert response.json()["detail"] == ("No prediction found for customer 999999.")


def test_get_prediction_history(
    api_dependencies,
    prediction_record: dict,
) -> None:
    """Verify retrieving prediction history with a specified limit."""

    client, _, prediction_repository = api_dependencies

    prediction_repository.get_predictions.return_value = [prediction_record]

    response = client.get("/predictions?limit=5")

    assert response.status_code == 200
    assert len(response.json()) == 1
    assert response.json()[0]["customer_id"] == 73

    prediction_repository.get_predictions.assert_called_once_with(limit=5)


def test_score_customer_invalid_payload(
    api_dependencies,
) -> None:
    """Verify invalid customer data is rejected by request validation."""

    client, scoring_service, _ = api_dependencies

    response = client.post(
        "/predictions/score",
        json={"customer_id": 73},
    )

    assert response.status_code == 422
    scoring_service.score_customer.assert_not_called()


def test_score_batch_empty_customers(
    api_dependencies,
) -> None:
    """Verify an empty batch request is rejected."""

    client, scoring_service, _ = api_dependencies

    response = client.post(
        "/predictions/score/batch",
        json={"customers": []},
    )

    assert response.status_code == 422
    scoring_service.score_customers.assert_not_called()


def test_get_prediction_history_invalid_limit(
    api_dependencies,
) -> None:
    """Verify an invalid history limit is rejected."""

    client, _, prediction_repository = api_dependencies

    response = client.get("/predictions?limit=0")

    assert response.status_code == 422
    prediction_repository.get_predictions.assert_not_called()
