-- Intermediate Model: INT_ORDERS_ENRICHED
-- Combines orders with customer details and payment status reconciliation

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
payments AS (
    SELECT 
        order_id,
        payment_method,
        payment_status,
        payment_amount,
        ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY payment_timestamp DESC) AS rn
    FROM {{ ref('stg_payments') }}
)

SELECT 
    o.order_id,
    o.event_id,
    o.customer_id,
    c.customer_name,
    c.email AS customer_email,
    c.state AS customer_state,
    o.order_status,
    o.order_amount,
    o.discount_amount,
    (o.order_amount - o.discount_amount) AS net_amount,
    o.shipping_state,
    o.order_timestamp,
    COALESCE(p.payment_method, 'UNPAID') AS payment_method,
    COALESCE(p.payment_status, 'PENDING') AS payment_status
FROM orders o
LEFT JOIN customers c ON o.customer_id = c.customer_id
LEFT JOIN payments p ON o.order_id = p.order_id AND p.rn = 1
