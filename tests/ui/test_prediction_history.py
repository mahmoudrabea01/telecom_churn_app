"""
Test purpose:
    Verify the Prediction History page loads without uncaught exceptions.

When to create:
    When creating or modifying the Prediction History page.

When to run:
    - After modifying the Prediction History page.
    - After changing history filters or table rendering.
    - After changing API client dependencies.

Related application files:
    src/telecom_churn_app/ui/pages/4_Prediction_History.py
    src/telecom_churn_app/ui/api_client.py
    src/telecom_churn_app/ui/dependencies.py
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parents[2]

PREDICTION_HISTORY_PAGE = (
    PROJECT_ROOT
    / "src"
    / "telecom_churn_app"
    / "ui"
    / "pages"
    / "4_Prediction_History.py"
)


def test_prediction_history_page_loads() -> None:
    """Verify the Prediction History page renders without exceptions."""

    assert (
        PREDICTION_HISTORY_PAGE.exists()
    ), f"Prediction History page not found: {PREDICTION_HISTORY_PAGE}"

    mock_api_client = MagicMock()
    mock_api_client.get_predictions.return_value = []

    with patch(
        "telecom_churn_app.ui.dependencies.get_api_client",
        return_value=mock_api_client,
    ):
        app = AppTest.from_file(str(PREDICTION_HISTORY_PAGE)).run(timeout=10)

    assert (
        not app.exception
    ), f"Prediction History page raised an exception: {app.exception}"
