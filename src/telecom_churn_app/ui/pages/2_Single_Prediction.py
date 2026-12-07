"""Single customer churn prediction page."""

import streamlit as st

from telecom_churn_app.ui.dependencies import get_api_client

st.title("Single Customer Prediction")

st.write("Enter customer information to estimate their churn probability.")

api_client = get_api_client()


# Customer information form
with st.form("single_prediction_form"):

    st.subheader("Customer Information")

    customer_id = st.number_input(
        "Customer ID",
        min_value=1,
        value=1,
        step=1,
    )

    col1, col2 = st.columns(2)

    with col1:
        age = st.number_input(
            "Age",
            min_value=0,
            max_value=120,
            value=30,
            step=1,
        )

        region = st.selectbox(
            "Region",
            ["Cairo", "Alex", "Delta", "UpperEgypt"],
        )

        plan_type = st.selectbox(
            "Plan Type",
            ["Basic", "Plus", "Premium"],
        )

        contract_type = st.selectbox(
            "Contract Type",
            ["Monthly", "Annual"],
        )

        tenure_months = st.number_input(
            "Tenure (Months)",
            min_value=0,
            value=12,
            step=1,
        )

        monthly_fee = st.number_input(
            "Monthly Fee",
            min_value=0.0,
            value=200.0,
            step=10.0,
        )

        autopay = st.selectbox(
            "Automatic Payment",
            options=[1, 0],
            format_func=lambda value: "Yes" if value == 1 else "No",
        )

    with col2:
        total_usage_minutes = st.number_input(
            "Total Usage Minutes",
            min_value=0.0,
            value=500.0,
            step=10.0,
        )

        total_data_gb = st.number_input(
            "Total Data Usage (GB)",
            min_value=0.0,
            value=20.0,
            step=1.0,
        )

        total_support_calls = st.number_input(
            "Total Support Calls",
            min_value=0,
            value=1,
            step=1,
        )

        total_late_payments = st.number_input(
            "Total Late Payments",
            min_value=0,
            value=0,
            step=1,
        )

        avg_usage_minutes = st.number_input(
            "Average Usage Minutes",
            min_value=0.0,
            value=50.0,
            step=5.0,
        )

        avg_data_gb = st.number_input(
            "Average Data Usage (GB)",
            min_value=0.0,
            value=2.0,
            step=0.5,
        )

        activity_days = st.number_input(
            "Activity Days",
            min_value=1,
            value=10,
            step=1,
        )

    submitted = st.form_submit_button(
        "Predict Churn",
        type="primary",
        use_container_width=True,
    )


# Generate prediction
if submitted:

    customer = {
        "customer_id": int(customer_id),
        "age": int(age),
        "region": region,
        "plan_type": plan_type,
        "contract_type": contract_type,
        "tenure_months": int(tenure_months),
        "monthly_fee": float(monthly_fee),
        "autopay": int(autopay),
        "total_usage_minutes": float(total_usage_minutes),
        "total_data_gb": float(total_data_gb),
        "total_support_calls": int(total_support_calls),
        "total_late_payments": int(total_late_payments),
        "avg_usage_minutes": float(avg_usage_minutes),
        "avg_data_gb": float(avg_data_gb),
        "activity_days": int(activity_days),
    }

    try:
        with st.spinner("Generating churn prediction..."):
            prediction = api_client.predict_customer(customer)

        st.divider()
        st.subheader("Prediction Result")

        col1, col2, col3 = st.columns(3)

        churn_probability = prediction["churn_probability"]
        risk_level = prediction["risk_level"]

        col1.metric(
            "Customer ID",
            prediction["customer_id"],
        )

        col2.metric(
            "Churn Probability",
            f"{churn_probability:.2%}",
        )

        col3.metric(
            "Risk Level",
            risk_level,
        )

        if risk_level == "High":
            st.error("This customer has a high churn risk.")

        elif risk_level == "Medium":
            st.warning("This customer has a medium churn risk.")

        else:
            st.success("This customer has a low churn risk.")

        st.progress(float(churn_probability))

        st.caption(f"Model Version: {prediction['model_version']}")

        st.info(
            "The prediction has been submitted to the backend "
            "and saved in the predictions database."
        )

    except (RuntimeError, KeyError, TypeError, ValueError) as exc:
        st.error(f"Unable to generate prediction: {exc}")
