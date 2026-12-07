"""Reusable chart components for the Streamlit dashboard."""

import pandas as pd
import streamlit as st


def display_churn_distribution(
    churned_customers: int,
    active_customers: int,
) -> None:
    """Display the distribution of churned and active customers."""

    data = pd.DataFrame(
        {
            "Customer Status": ["Churned", "Active"],
            "Customers": [churned_customers, active_customers],
        }
    )

    st.subheader("Customer Churn Distribution")

    st.bar_chart(
        data,
        x="Customer Status",
        y="Customers",
        color="Customer Status",
    )


def display_risk_distribution(
    predictions: pd.DataFrame,
) -> None:
    """Display the distribution of customer risk levels."""

    if predictions.empty:
        st.info("No prediction data available.")
        return

    if "risk_level" not in predictions.columns:
        st.warning("Risk level information is unavailable.")
        return

    risk_counts = (
        predictions["risk_level"]
        .value_counts()
        .reindex(["Low", "Medium", "High"], fill_value=0)
        .rename_axis("Risk Level")
        .reset_index(name="Customers")
    )

    st.subheader("Customer Risk Distribution")

    st.bar_chart(
        risk_counts,
        x="Risk Level",
        y="Customers",
        color="Risk Level",
    )


def display_churn_by_category(
    data: pd.DataFrame,
    category_column: str,
    title: str,
) -> None:
    """Display churn distribution across a customer category."""

    required_columns = {category_column, "churned"}

    if not required_columns.issubset(data.columns):
        st.warning("Required category data is unavailable.")
        return

    if data.empty:
        st.info("No data available.")
        return

    churn_data = (
        data.groupby(category_column)["churned"]
        .sum()
        .reset_index(name="Churned Customers")
    )

    st.subheader(title)

    st.bar_chart(
        churn_data,
        x=category_column,
        y="Churned Customers",
    )
