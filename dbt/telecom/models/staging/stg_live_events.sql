SELECT
    event_id,
    customer_id,
    event_type,
    usage_minutes,
    data_gb,
    created_at
FROM {{ source('telecom_raw', 'live_events') }}