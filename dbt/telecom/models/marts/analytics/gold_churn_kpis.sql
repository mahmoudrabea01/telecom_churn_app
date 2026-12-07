SELECT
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

FROM {{ ref('stg_customers') }}