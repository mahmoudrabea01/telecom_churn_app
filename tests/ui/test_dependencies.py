"""
Test purpose:
    Verify Streamlit UI dependency initialization and API client caching.

When to create:
    When creating or modifying UI dependency management.

When to run:
    - After modifying ui/dependencies.py.
    - After changing APIClient initialization.
    - After changing Streamlit resource caching.

Related application files:
    src/telecom_churn_app/ui/dependencies.py
    src/telecom_churn_app/ui/api_client.py
"""

from unittest.mock import MagicMock, patch

from telecom_churn_app.ui.dependencies import get_api_client


def test_get_api_client_creates_client() -> None:
    """Verify the dependency creates an APIClient."""

    get_api_client.clear()

    try:
        with patch("telecom_churn_app.ui.dependencies.APIClient") as mock_api_client:

            expected_client = MagicMock()
            mock_api_client.return_value = expected_client

            result = get_api_client()

            assert result is expected_client
            mock_api_client.assert_called_once()
    finally:
        get_api_client.clear()


def test_get_api_client_caches_client() -> None:
    """Verify repeated calls reuse the cached APIClient."""

    get_api_client.clear()

    try:
        with patch("telecom_churn_app.ui.dependencies.APIClient") as mock_api_client:

            expected_client = MagicMock()
            mock_api_client.return_value = expected_client

            first_result = get_api_client()
            second_result = get_api_client()

            assert first_result is second_result
            assert mock_api_client.call_count == 1
    finally:
        get_api_client.clear()
