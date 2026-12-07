WITH customer_segments AS (

    SELECT
        customer_id,
        contract_type,
        plan_type,

        CASE
            WHEN total_support_calls > 0 THEN 1
            ELSE 0
        END AS support_call,

        churned

    FROM {{ ref('int_customer_churn_features') }}

)

SELECT
    contract_type,
    plan_type,
    support_call,

    COUNT(*) AS total_customers,

    SUM(CASE
        WHEN churned = 1 THEN 1
        ELSE 0
    END) AS churned_customers,

    SUM(CASE
        WHEN churned = 0 THEN 1
        ELSE 0
    END) AS active_customers,

    ROUND(
        100.0 * SUM(CASE
            WHEN churned = 1 THEN 1
            ELSE 0
        END) / NULLIF(COUNT(*), 0),
        2
    ) AS churn_rate_percentage

FROM customer_segments

GROUP BY
    contract_type,
    plan_type,
    support_call