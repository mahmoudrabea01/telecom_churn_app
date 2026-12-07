SELECT
    c.customer_id,

    -- Customer attributes
    c.age,
    c.region,
    c.plan_type,
    c.contract_type,
    c.tenure_months,
    c.monthly_fee,
    c.autopay,

    -- Activity features
    COALESCE(a.total_usage_minutes, 0) AS total_usage_minutes,
    COALESCE(a.total_data_gb, 0) AS total_data_gb,
    COALESCE(a.total_support_calls, 0) AS total_support_calls,
    COALESCE(a.total_late_payments, 0) AS total_late_payments,
    COALESCE(a.avg_usage_minutes, 0) AS avg_usage_minutes,
    COALESCE(a.avg_data_gb, 0) AS avg_data_gb,
    COALESCE(a.activity_days, 0) AS activity_days,
    a.last_activity_date,

    -- Target
    c.churned

FROM {{ ref('stg_customers') }} AS c

LEFT JOIN {{ ref('int_customer_activity') }} AS a
    ON c.customer_id = a.customer_id