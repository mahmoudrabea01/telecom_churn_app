"""Repository for retrieving updated customer churn features."""

from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from telecom_churn_app.core.database import get_engine

CUSTOMER_FEATURE_QUERY = text("""
    WITH historical_activity AS (
        SELECT
            COUNT(*) AS historical_record_count
        FROM raw.daily_activity
        WHERE customer_id = :customer_id
    ),

    live_activity AS (
        SELECT
            COUNT(*) FILTER (
                WHERE event_type = 'usage'
            ) AS live_usage_record_count,

            COALESCE(
                SUM(usage_minutes) FILTER (
                    WHERE event_type = 'usage'
                ),
                0
            ) AS live_usage_minutes,

            COALESCE(
                SUM(data_gb) FILTER (
                    WHERE event_type = 'usage'
                ),
                0
            ) AS live_data_gb,

            COUNT(*) FILTER (
                WHERE event_type = 'support'
            ) AS live_support_calls,

            COUNT(*) FILTER (
                WHERE event_type = 'late_payment'
            ) AS live_late_payments

        FROM raw.live_events
        WHERE customer_id = :customer_id
    ),

    activity_dates AS (
        SELECT activity_date
        FROM raw.daily_activity
        WHERE customer_id = :customer_id

        UNION

        SELECT (created_at AT TIME ZONE 'UTC')::date
        FROM raw.live_events
        WHERE customer_id = :customer_id
          AND event_type = 'usage'
    ),

    combined_activity AS (
        SELECT COUNT(*) AS activity_days
        FROM activity_dates
    )

    SELECT
        ml.customer_id,
        ml.age,
        ml.region,
        ml.plan_type,
        ml.contract_type,
        ml.tenure_months,
        ml.monthly_fee,
        ml.autopay,

        ml.total_usage_minutes + la.live_usage_minutes
            AS total_usage_minutes,

        ml.total_data_gb + la.live_data_gb
            AS total_data_gb,

        ml.total_support_calls + la.live_support_calls
            AS total_support_calls,

        ml.total_late_payments + la.live_late_payments
            AS total_late_payments,

        (
            ml.total_usage_minutes + la.live_usage_minutes
        ) / NULLIF(
            ha.historical_record_count + la.live_usage_record_count,
            0
        ) AS avg_usage_minutes,

        (
            ml.total_data_gb + la.live_data_gb
        ) / NULLIF(
            ha.historical_record_count + la.live_usage_record_count,
            0
        ) AS avg_data_gb,

        ca.activity_days

    FROM analytics.ml_customer_churn_dataset AS ml

    CROSS JOIN historical_activity AS ha
    CROSS JOIN live_activity AS la
    CROSS JOIN combined_activity AS ca

    WHERE ml.customer_id = :customer_id
""")


class FeatureRepository:
    """Retrieve model-ready customer features from PostgreSQL."""

    def __init__(self, engine: Engine | None = None) -> None:
        self.engine = engine if engine is not None else get_engine()

    def get_customer_features(
        self,
        customer_id: int,
    ) -> dict[str, Any] | None:
        """Retrieve historical and real-time features for one customer."""

        with self.engine.connect() as connection:
            result = (
                connection.execute(
                    CUSTOMER_FEATURE_QUERY,
                    {"customer_id": customer_id},
                )
                .mappings()
                .first()
            )

        if result is None:
            return None

        return dict(result)
