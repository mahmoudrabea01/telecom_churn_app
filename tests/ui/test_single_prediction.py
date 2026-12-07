"""
Test purpose:
    Verify the Single Prediction Streamlit page renders successfully.

When to create:
    When creating or modifying the Single Prediction page.

When to run:
    - After modifying the Single Prediction page.
    - After changing its input fields or prediction workflow.
    - After changing API client dependencies.

Related application files:
    src/telecom_churn_app/ui/pages/2_Single_Prediction.py
    src/telecom_churn_app/ui/api_client.py
    src/telecom_churn_app/ui/dependencies.py
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SINGLE_PREDICTION_PAGE = (
    PROJECT_ROOT
    / "src"
    / "telecom_churn_app"
    / "ui"
    / "pages"
    / "2_Single_Prediction.py"
)


def test_single_prediction_page_loads() -> None:
    """Verify the Single Prediction page renders without exceptions."""

    assert (
        SINGLE_PREDICTION_PAGE.exists()
    ), f"Single Prediction page not found: {SINGLE_PREDICTION_PAGE}"

    mock_api_client = MagicMock()

    with patch(
        "telecom_churn_app.ui.dependencies.get_api_client",
        return_value=mock_api_client,
    ):
        app = AppTest.from_file(str(SINGLE_PREDICTION_PAGE)).run(timeout=10)

    assert (
        not app.exception
    ), f"Single Prediction page raised an exception: {app.exception}"
