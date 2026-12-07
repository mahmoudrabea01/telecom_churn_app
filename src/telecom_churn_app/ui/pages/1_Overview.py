"""Overview page for the Telecom Customer Churn dashboard."""

import pandas as pd
import streamlit as st

from telecom_churn_app.ui.components.charts import (
    display_risk_distribution,
)
from telecom_churn_app.ui.dependencies import get_api_client

st.title("Dashboard Overview")

st.write(
    "Monitor saved customer churn predictions " "and analyze customer risk levels."
)

api_client = get_api_client()


@st.cache_data(ttl=30)
def load_predictions() -> pd.DataFrame:
    """Retrieve saved predictions from the API."""

    predictions = api_client.get_predictions(limit=1000)

    if not isinstance(predictions, list):
        raise ValueError("Unexpected prediction response format.")

    return pd.DataFrame(predictions)


# Refresh dashboard
if st.button("Refresh Dashboard", icon="🔄"):
    load_predictions.clear()


try:
    predictions = load_predictions()

    if predictions.empty:
        st.info(
            "No saved predictions are available yet. "
            "Generate some predictions to populate the dashboard."
        )
        st.stop()

    # Prepare metrics
    total_predictions = len(predictions)

    high_risk_customers = int((predictions["risk_level"] == "High").sum())

    medium_risk_customers = int((predictions["risk_level"] == "Medium").sum())

    low_risk_customers = int((predictions["risk_level"] == "Low").sum())

    average_probability = predictions["churn_probability"].mean()

    # Main metrics
    st.subheader("Prediction Metrics")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Total Predictions",
        f"{total_predictions:,}",
    )

    col2.metric(
        "High Risk",
        f"{high_risk_customers:,}",
    )

    col3.metric(
        "Medium Risk",
        f"{medium_risk_customers:,}",
    )

    col4.metric(
        "Average Churn Probability",
        f"{average_probability:.2%}",
    )

    # Risk distribution
    st.divider()

    display_risk_distribution(predictions)

    # Prediction table
    st.divider()

    st.subheader("Recent Predictions")

    display_columns = [
        "customer_id",
        "churn_probability",
        "risk_level",
        "model_version",
        "updated_at",
    ]

    available_columns = [
        column for column in display_columns if column in predictions.columns
    ]

    display_data = predictions[available_columns].copy()

    if "churn_probability" in display_data.columns:
        display_data["churn_probability"] = display_data["churn_probability"].map(
            lambda value: f"{value:.2%}"
        )

    st.dataframe(
        display_data,
        use_container_width=True,
        hide_index=True,
    )

except (RuntimeError, ValueError, KeyError) as exc:
    st.error(f"Unable to load dashboard data: {exc}")
