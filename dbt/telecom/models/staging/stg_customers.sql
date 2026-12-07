SELECT
    customer_id,
    age,
    region,
    plan_type,
    contract_type,
    tenure_months,
    monthly_fee,
    autopay,
    churned
FROM {{ source('telecom_raw', 'customers') }}