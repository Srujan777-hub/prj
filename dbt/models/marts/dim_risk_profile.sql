-- Data Mart: DIM_RISK_PROFILE
-- Customer Risk & Trustworthiness Dimension

WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
payments AS (
    SELECT * FROM {{ ref('stg_payments') }}
),
agg_orders AS (
    SELECT 
        customer_id,
        COUNT(order_id) AS total_orders_placed,
        SUM(order_amount) AS total_spend,
        MAX(order_amount) AS max_single_order_amount,
        SUM(CASE WHEN order_status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_order_count
    FROM orders
    GROUP BY customer_id
),
agg_payments AS (
    SELECT 
        o.customer_id,
        SUM(CASE WHEN p.payment_status = 'FAILED' THEN 1 ELSE 0 END) AS payment_failure_count
    FROM payments p
    JOIN orders o ON p.order_id = o.order_id
    GROUP BY o.customer_id
)

SELECT 
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.country,
    COALESCE(ao.total_orders_placed, 0) AS total_orders_placed,
    COALESCE(ao.total_spend, 0.0) AS total_spend,
    COALESCE(ao.max_single_order_amount, 0.0) AS max_single_order_amount,
    COALESCE(ao.cancelled_order_count, 0) AS cancelled_order_count,
    COALESCE(ap.payment_failure_count, 0) AS payment_failure_count,
    CASE 
        WHEN COALESCE(ap.payment_failure_count, 0) >= 2 THEN 'HIGH_RISK'
        WHEN COALESCE(ao.cancelled_order_count, 0) >= 3 THEN 'ELEVATED_WATCH'
        WHEN COALESCE(ao.total_spend, 0) > 2000 THEN 'TRUSTED_VIP'
        ELSE 'STANDARD'
    END AS customer_trust_segment,
    CURRENT_TIMESTAMP AS profile_calculated_at
FROM customers c
LEFT JOIN agg_orders ao ON c.customer_id = ao.customer_id
LEFT JOIN agg_payments ap ON c.customer_id = ap.customer_id
