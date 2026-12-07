"""Shared dependencies for the Streamlit application."""

import streamlit as st

from telecom_churn_app.ui.api_client import APIClient


@st.cache_resource
def get_api_client() -> APIClient:
    """Return a shared API client instance."""

    return APIClient()
