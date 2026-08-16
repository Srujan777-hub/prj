-- Data Mart: DIM_PAYMENT

WITH payments AS (
    SELECT * FROM {{ ref('stg_payments') }}
)

SELECT 
    payment_id,
    event_id,
    order_id,
    payment_method,
    payment_status,
    payment_amount,
    payment_timestamp
FROM payments
