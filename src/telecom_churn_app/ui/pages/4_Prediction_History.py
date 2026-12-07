"""Prediction history page."""

import pandas as pd
import streamlit as st

from telecom_churn_app.ui.dependencies import get_api_client

st.title("Prediction History")

st.write("Explore previously generated and saved customer churn predictions.")

api_client = get_api_client()


# Filters
col1, col2 = st.columns(2)

with col1:
    customer_id = st.number_input(
        "Search by Customer ID (0 = all customers)",
        min_value=0,
        value=0,
        step=1,
    )

with col2:
    risk_filter = st.selectbox(
        "Filter by Risk Level",
        ["All", "Low", "Medium", "High"],
    )

limit = st.select_slider(
    "Number of records",
    options=[50, 100, 250, 500, 1000],
    value=100,
)


if st.button("Load Prediction History", type="primary"):
    try:
        with st.spinner("Loading prediction history..."):

            if customer_id > 0:
                prediction = api_client.get_customer_prediction(int(customer_id))
                records = [prediction]

            else:
                records = api_client.get_predictions(limit=limit)

            if not isinstance(records, list):
                raise ValueError("Unexpected prediction response format.")

            st.session_state["prediction_history"] = pd.DataFrame(records)

    except (RuntimeError, ValueError, TypeError) as exc:
        st.error(f"Unable to load prediction history: {exc}")


# Display history
if "prediction_history" in st.session_state:

    history = st.session_state["prediction_history"].copy()

    if not history.empty:

        if risk_filter != "All" and "risk_level" in history.columns:
            history = history[history["risk_level"] == risk_filter]

        st.divider()
        st.subheader("Saved Predictions")

        col1, col2, col3 = st.columns(3)

        col1.metric("Records", f"{len(history):,}")

        col2.metric(
            "High Risk",
            int((history["risk_level"] == "High").sum()),
        )

        col3.metric(
            "Average Churn Probability",
            f"{history['churn_probability'].mean():.2%}",
        )

        display_columns = [
            "customer_id",
            "churn_probability",
            "risk_level",
            "model_version",
            "updated_at",
        ]

        available_columns = [
            column for column in display_columns if column in history.columns
        ]

        display_data = history[available_columns].copy()

        if "churn_probability" in display_data.columns:
            display_data["churn_probability"] = display_data["churn_probability"].map(
                lambda value: f"{value:.2%}"
            )

        st.dataframe(
            display_data,
            use_container_width=True,
            hide_index=True,
        )

        csv_data = history.to_csv(index=False).encode("utf-8")

        st.download_button(
            "Download Prediction History",
            data=csv_data,
            file_name="telecom_prediction_history.csv",
            mime="text/csv",
        )

    else:
        st.info("No prediction records match your filters.")
