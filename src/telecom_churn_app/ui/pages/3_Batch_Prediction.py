"""Batch customer churn prediction page."""

from io import BytesIO

import pandas as pd
import streamlit as st

from typing import Any
from telecom_churn_app.ml.dataset import FEATURE_COLUMNS
from telecom_churn_app.ui.dependencies import get_api_client

st.title("Batch Customer Prediction")

st.write(
    "Upload a CSV file containing customer features "
    "to generate churn predictions for multiple customers."
)

api_client = get_api_client()


# Expected CSV columns
REQUIRED_COLUMNS = ["customer_id", *FEATURE_COLUMNS]


# CSV upload
uploaded_file = st.file_uploader(
    "Upload Customer CSV",
    type=["csv"],
    help="Upload a CSV containing customer_id and all 14 model features.",
)


if uploaded_file is not None:

    try:
        customers_df = pd.read_csv(uploaded_file)

        st.subheader("Uploaded Data")

        st.dataframe(
            customers_df.head(10),
            use_container_width=True,
            hide_index=True,
        )

        # Validate columns
        missing_columns = [
            column for column in REQUIRED_COLUMNS if column not in customers_df.columns
        ]

        if missing_columns:
            st.error(f"Missing required columns: {', '.join(missing_columns)}")
            st.stop()

        if customers_df.empty:
            st.warning("The uploaded CSV contains no customer records.")
            st.stop()

        if len(customers_df) > 1000:
            st.error(
                "The maximum batch size is 1,000 customers. "
                "Please upload a smaller CSV."
            )
            st.stop()

        # Select only required columns
        customers_df = customers_df[REQUIRED_COLUMNS].copy()

        if customers_df.isnull().any().any():
            st.error(
                "The CSV contains missing values. "
                "Please clean the data before submitting."
            )
            st.stop()

        if customers_df["customer_id"].duplicated().any():
            st.error(
                "Duplicate customer IDs were found. "
                "Each customer must appear only once."
            )
            st.stop()

        st.success(f"{len(customers_df):,} customers are ready for prediction.")

        # Submit batch
        if st.button(
            "Generate Batch Predictions",
            type="primary",
            use_container_width=True,
        ):

            customers: list[dict[str, Any]] = [
                {str(key): value for key, value in record.items()}
                for record in customers_df.to_dict(orient="records")
            ]

            try:
                with st.spinner("Generating batch predictions..."):
                    response = api_client.predict_batch(customers)

                results = pd.DataFrame(response["predictions"])

                st.session_state["batch_prediction_results"] = results

                st.success(f"Successfully generated {len(results):,} predictions.")

            except (RuntimeError, KeyError, TypeError, ValueError) as exc:
                st.error(f"Unable to generate predictions: {exc}")

    except (pd.errors.ParserError, UnicodeDecodeError, ValueError) as exc:
        st.error(f"Unable to read the uploaded CSV: {exc}")


# Display results
if "batch_prediction_results" in st.session_state:

    results = st.session_state["batch_prediction_results"]

    if not results.empty:

        st.divider()
        st.subheader("Batch Prediction Results")

        col1, col2, col3 = st.columns(3)

        col1.metric("Total Predictions", f"{len(results):,}")

        col2.metric(
            "High Risk",
            int((results["risk_level"] == "High").sum()),
        )

        col3.metric(
            "Average Churn Probability",
            f"{results['churn_probability'].mean():.2%}",
        )

        st.dataframe(
            results,
            use_container_width=True,
            hide_index=True,
        )

        # Download results
        csv_data = results.to_csv(index=False).encode("utf-8")

        st.download_button(
            label="Download Prediction Results",
            data=csv_data,
            file_name="telecom_churn_predictions.csv",
            mime="text/csv",
            use_container_width=True,
        )
