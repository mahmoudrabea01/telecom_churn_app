"""Reusable metric components for the Streamlit dashboard."""

import streamlit as st


def display_metric(
    label: str,
    value: str | int | float,
    help_text: str | None = None,
    delta: str | None = None,
) -> None:
    """Display a single dashboard metric."""

    st.metric(
        label=label,
        value=value,
        delta=delta,
        help=help_text,
    )


def display_metrics(
    total_customers: int,
    churned_customers: int,
    churn_rate: float,
    high_risk_customers: int,
) -> None:
    """Display the main customer churn KPIs."""

    col1, col2, col3, col4 = st.columns(4)

    with col1:
        display_metric(
            label="Total Customers",
            value=f"{total_customers:,}",
            help_text="Total customers represented in the dataset.",
        )

    with col2:
        display_metric(
            label="Churned Customers",
            value=f"{churned_customers:,}",
            help_text="Number of customers who have churned.",
        )

    with col3:
        display_metric(
            label="Churn Rate",
            value=f"{churn_rate:.2f}%",
            help_text="Percentage of customers who have churned.",
        )

    with col4:
        display_metric(
            label="High Risk Customers",
            value=f"{high_risk_customers:,}",
            help_text="Customers classified as high churn risk.",
        )
