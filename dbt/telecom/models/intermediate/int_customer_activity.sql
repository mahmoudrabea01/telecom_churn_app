WITH customer_activity AS (

    SELECT
        customer_id,

        SUM(usage_minutes) AS total_usage_minutes,

        SUM(data_gb) AS total_data_gb,

        SUM(support_call) AS total_support_calls,

        SUM(late_payment) AS total_late_payments,

        AVG(usage_minutes) AS avg_usage_minutes,

        AVG(data_gb) AS avg_data_gb,

        COUNT(DISTINCT activity_date) AS activity_days,

        MAX(activity_date) AS last_activity_date

    FROM {{ ref('stg_daily_activity') }}

    GROUP BY customer_id

)

SELECT *
FROM customer_activity