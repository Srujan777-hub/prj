-- Staging Model: STG_ORDERS
-- Standardizes raw orders data, typecasts timestamps, and enforces filtering rules

WITH raw_orders AS (
    SELECT * FROM {{ source('raw', 'orders') }}
)

SELECT 
    CAST(order_id AS INT) AS order_id,
    TRIM(event_id) AS event_id,
    CAST(customer_id AS INT) AS customer_id,
    UPPER(TRIM(order_status)) AS order_status,
    CAST(order_amount AS DECIMAL(12,2)) AS order_amount,
    CAST(discount_amount AS DECIMAL(12,2)) AS discount_amount,
    UPPER(TRIM(shipping_state)) AS shipping_state,
    CAST(order_timestamp AS TIMESTAMP) AS order_timestamp,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM raw_orders
WHERE customer_id IS NOT NULL 
  AND order_amount > 0
