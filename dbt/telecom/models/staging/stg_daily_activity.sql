SELECT
    event_id,
    customer_id,
    activity_date,
    usage_minutes,
    data_gb,
    support_call,
    late_payment
FROM {{ source('telecom_raw', 'daily_activity') }}