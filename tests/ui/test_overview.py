"""
Test purpose:
    Verify the Streamlit Overview page loads without uncaught exceptions.

When to create:
    When creating or modifying the Overview page.

When to run:
    - After modifying the Overview page.
    - After modifying dashboard components.
    - After changing the API client or UI dependencies.

Related application files:
    src/telecom_churn_app/ui/pages/1_Overview.py
    src/telecom_churn_app/ui/components/metrics.py
    src/telecom_churn_app/ui/components/charts.py
    src/telecom_churn_app/ui/api_client.py
    src/telecom_churn_app/ui/dependencies.py
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parents[2]

OVERVIEW_PAGE = (
    PROJECT_ROOT / "src" / "telecom_churn_app" / "ui" / "pages" / "1_Overview.py"
)


def test_overview_page_loads() -> None:
    """Verify the Overview page executes without uncaught exceptions."""

    assert OVERVIEW_PAGE.exists(), f"Overview page not found: {OVERVIEW_PAGE}"

    mock_api_client = MagicMock()
    mock_api_client.get_predictions.return_value = []

    with patch(
        "telecom_churn_app.ui.dependencies.get_api_client",
        return_value=mock_api_client,
    ):
        app = AppTest.from_file(str(OVERVIEW_PAGE)).run(timeout=10)

    assert not app.exception, f"Overview page raised an exception: {app.exception}"

    mock_api_client.get_predictions.assert_called_once()
