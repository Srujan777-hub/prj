-- Data Mart: FACT_ORDERS

WITH enriched AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
)

SELECT 
    order_id,
    event_id,
    customer_id,
    order_status,
    payment_method,
    payment_status,
    shipping_state,
    order_amount AS gross_revenue,
    discount_amount,
    net_amount,
    order_timestamp,
    CAST(STRFTIME(order_timestamp, '%Y%m%d') AS INT) AS date_key
FROM enriched
