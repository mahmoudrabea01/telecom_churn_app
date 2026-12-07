"""Main entry point for the Telecom Customer Churn Streamlit app."""

import streamlit as st

from telecom_churn_app.ui.dependencies import get_api_client

# Page configuration
st.set_page_config(
    page_title="Telecom Churn Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


# Shared API client
api_client = get_api_client()


# Application header
st.title("📊 Telecom Customer Churn Dashboard")

st.caption(
    "Monitor customer churn, generate predictions, " "and analyze customer risk."
)


# API connection status
with st.sidebar:
    st.header("Navigation")

    try:
        health = api_client.health_check()

        if health.get("status") == "healthy":
            st.success("API Connected")
        else:
            st.warning("API is responding but not healthy.")

    except RuntimeError as exc:
        st.error("API Disconnected")
        st.caption(str(exc))


# Application pages
overview_page = st.Page(
    "pages/1_Overview.py",
    title="Overview",
    icon="📊",
    default=True,
)

single_prediction_page = st.Page(
    "pages/2_Single_Prediction.py",
    title="Single Prediction",
    icon="👤",
)

batch_prediction_page = st.Page(
    "pages/3_Batch_Prediction.py",
    title="Batch Prediction",
    icon="📁",
)

prediction_history_page = st.Page(
    "pages/4_Prediction_History.py",
    title="Prediction History",
    icon="📜",
)


# Navigation
navigation = st.navigation(
    [
        overview_page,
        single_prediction_page,
        batch_prediction_page,
        prediction_history_page,
    ]
)

navigation.run()
