# --------------------------------------------------
# Model features
# --------------------------------------------------

CATEGORICAL_FEATURES = (
    "region",
    "plan_type",
    "contract_type",
)

NUMERIC_FEATURES = (
    "age",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "avg_daily_minutes",
    "avg_daily_data_gb",
    "support_calls_30d",
    "late_payments_30d",
    "days_since_last_activity",
)

MODEL_FEATURES = CATEGORICAL_FEATURES + NUMERIC_FEATURES


# --------------------------------------------------
# Prediction risk thresholds
# --------------------------------------------------

LOW_RISK_THRESHOLD = 0.30
HIGH_RISK_THRESHOLD = 0.70


# --------------------------------------------------
# Kafka event contract
# --------------------------------------------------

LIVE_EVENT_TYPES = (
    "usage",
    "support",
    "late_payment",
)


# --------------------------------------------------
# Database schemas
# --------------------------------------------------

RAW_SCHEMA = "raw"
ANALYTICS_SCHEMA = "analytics"
SERVING_SCHEMA = "serving"
