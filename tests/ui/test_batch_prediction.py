"""
Test purpose:
    Verify the Batch Prediction page loads and renders its CSV uploader.

When to create:
    When creating or modifying the Batch Prediction page.

When to run:
    - After modifying the Batch Prediction page.
    - After changing CSV validation or batch prediction logic.
    - After changing API client dependencies.

Related application files:
    src/telecom_churn_app/ui/pages/3_Batch_Prediction.py
    src/telecom_churn_app/ui/api_client.py
    src/telecom_churn_app/ui/dependencies.py
"""

from pathlib import Path
from unittest.mock import MagicMock, patch

from streamlit.testing.v1 import AppTest

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BATCH_PREDICTION_PAGE = (
    PROJECT_ROOT
    / "src"
    / "telecom_churn_app"
    / "ui"
    / "pages"
    / "3_Batch_Prediction.py"
)


def test_batch_prediction_page_loads() -> None:
    """Verify the Batch Prediction page renders without exceptions."""

    assert (
        BATCH_PREDICTION_PAGE.exists()
    ), f"Batch Prediction page not found: {BATCH_PREDICTION_PAGE}"

    mock_api_client = MagicMock()

    with patch(
        "telecom_churn_app.ui.dependencies.get_api_client",
        return_value=mock_api_client,
    ):
        app = AppTest.from_file(str(BATCH_PREDICTION_PAGE)).run(timeout=10)

    assert (
        not app.exception
    ), f"Batch Prediction page raised an exception: {app.exception}"

    assert len(app.get("file_uploader")) > 0
