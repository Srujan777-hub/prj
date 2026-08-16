-- Staging Model: STG_PAYMENTS

WITH raw_payments AS (
    SELECT * FROM {{ source('raw', 'payments') }}
)

SELECT 
    CAST(payment_id AS INT) AS payment_id,
    TRIM(event_id) AS event_id,
    CAST(order_id AS INT) AS order_id,
    UPPER(TRIM(payment_method)) AS payment_method,
    UPPER(TRIM(payment_status)) AS payment_status,
    CAST(amount AS DECIMAL(12,2)) AS payment_amount,
    CAST(payment_timestamp AS TIMESTAMP) AS payment_timestamp
FROM raw_payments
WHERE payment_id IS NOT NULL
  AND amount >= 0
