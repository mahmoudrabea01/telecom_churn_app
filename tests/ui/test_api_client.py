"""
Test purpose:
    Verify APIClient configuration, HTTP requests, response handling,
    error handling, and session cleanup.

When to create:
    When creating or modifying the Streamlit API client.

When to run:
    - After modifying api_client.py.
    - After changing API endpoint paths or request payloads.
    - After changing HTTP error handling.
    - During Streamlit integration testing.

Related application files:
    src/telecom_churn_app/ui/api_client.py
    src/telecom_churn_app/api/routes/health.py
    src/telecom_churn_app/api/routes/predictions.py
"""

from unittest.mock import MagicMock

import pytest
import requests

from telecom_churn_app.ui.api_client import APIClient


@pytest.fixture
def api_client():
    """Provide an APIClient with a mocked HTTP response."""

    client = APIClient(base_url="http://localhost:8000/")

    response = MagicMock()
    response.json.return_value = {"status": "success"}

    client.session.request = MagicMock(return_value=response)

    yield client, response

    client.close()


def test_api_client_initialization() -> None:
    """Verify API client initialization and configuration."""

    client = APIClient(base_url="http://localhost:8000/")

    try:
        assert client.base_url == "http://localhost:8000"
        assert isinstance(client.session, requests.Session)
        assert client.session.headers["Content-Type"] == "application/json"
    finally:
        client.close()


def test_health_check(api_client) -> None:
    """Verify the health check sends a GET request."""

    client, response = api_client

    result = client.health_check()

    assert result == {"status": "success"}

    client.session.request.assert_called_once_with(
        method="GET",
        url="http://localhost:8000/health",
        timeout=30,
    )

    response.raise_for_status.assert_called_once()
    response.json.assert_called_once()


def test_predict_customer(api_client) -> None:
    """Verify single-customer prediction sends the correct payload."""

    client, _ = api_client

    customer = {
        "customer_id": 73,
        "age": 35,
        "region": "Cairo",
    }

    result = client.predict_customer(customer)

    assert result == {"status": "success"}

    client.session.request.assert_called_once_with(
        method="POST",
        url="http://localhost:8000/predictions/score",
        timeout=30,
        json=customer,
    )


def test_predict_batch(api_client) -> None:
    """Verify batch prediction sends the correct customer list."""

    client, _ = api_client

    customers = [
        {"customer_id": 73},
        {"customer_id": 74},
    ]

    result = client.predict_batch(customers)

    assert result == {"status": "success"}

    client.session.request.assert_called_once_with(
        method="POST",
        url="http://localhost:8000/predictions/score/batch",
        timeout=30,
        json={"customers": customers},
    )


def test_get_customer_prediction(api_client) -> None:
    """Verify retrieving a prediction for a specific customer."""

    client, _ = api_client

    result = client.get_customer_prediction(73)

    assert result == {"status": "success"}

    client.session.request.assert_called_once_with(
        method="GET",
        url="http://localhost:8000/predictions/73",
        timeout=30,
    )


def test_get_predictions(api_client) -> None:
    """Verify retrieving prediction history with a specified limit."""

    client, _ = api_client

    result = client.get_predictions(limit=25)

    assert result == {"status": "success"}

    client.session.request.assert_called_once_with(
        method="GET",
        url="http://localhost:8000/predictions",
        timeout=30,
        params={"limit": 25},
    )


def test_connection_error(api_client) -> None:
    """Verify connection errors are converted into RuntimeError."""

    client, _ = api_client

    client.session.request.side_effect = requests.ConnectionError

    with pytest.raises(
        RuntimeError,
        match="Cannot connect to the API",
    ):
        client.health_check()


def test_timeout_error(api_client) -> None:
    """Verify request timeouts are converted into RuntimeError."""

    client, _ = api_client

    client.session.request.side_effect = requests.Timeout

    with pytest.raises(
        RuntimeError,
        match="The API request timed out",
    ):
        client.health_check()


def test_http_error(api_client) -> None:
    """Verify HTTP errors are converted into RuntimeError."""

    client, response = api_client

    response.status_code = 503
    response.json.return_value = {"detail": "Service unavailable"}

    response.raise_for_status.side_effect = requests.HTTPError(response=response)

    with pytest.raises(
        RuntimeError,
        match="API error \\(503\\)",
    ):
        client.health_check()


def test_close_session(api_client) -> None:
    """Verify closing the API client closes its HTTP session."""

    client, _ = api_client

    client.session.close = MagicMock()

    client.close()

    client.session.close.assert_called_once()
