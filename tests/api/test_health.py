"""
Test purpose:
    Verify the FastAPI health endpoint responds successfully.

When to create:
    When creating or modifying the API health route.

When to run:
    - After modifying the health endpoint.
    - After modifying API application initialization.
    - During API integration testing.

Related application files:
    src/telecom_churn_app/api/main.py
    src/telecom_churn_app/api/routes/health.py
"""

from fastapi.testclient import TestClient

from telecom_churn_app.api.main import app

client = TestClient(app)


def test_health_endpoint() -> None:
    """Verify the health endpoint returns HTTP 200."""

    response = client.get("/health")

    assert response.status_code == 200
    assert isinstance(response.json(), dict)
