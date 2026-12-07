
SELECT
    customer_id,

    -- Customer features
    age,
    region,
    plan_type,
    contract_type,
    tenure_months,
    monthly_fee,
    autopay,

    -- Activity features
    total_usage_minutes,
    total_data_gb,
    total_support_calls,
    total_late_payments,
    avg_usage_minutes,
    avg_data_gb,
    activity_days,

    -- Target
    churned

FROM {{ ref('int_customer_churn_features') }}

-- Include only customers with historical activity.
WHERE activity_days > 0
