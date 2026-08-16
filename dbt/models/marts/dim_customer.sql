-- Data Mart: DIM_CUSTOMER

WITH customers AS (
    SELECT * FROM {{ ref('stg_customers') }}
),
orders AS (
    SELECT 
        customer_id,
        COUNT(order_id) AS total_orders,
        SUM(order_amount) AS lifetime_value,
        MIN(order_timestamp) AS first_order_date,
        MAX(order_timestamp) AS last_order_date
    FROM {{ ref('stg_orders') }}
    GROUP BY customer_id
)

SELECT 
    c.customer_id,
    c.customer_name,
    c.email,
    c.city,
    c.state,
    c.country,
    c.created_at AS customer_since,
    COALESCE(o.total_orders, 0) AS total_orders,
    COALESCE(o.lifetime_value, 0.0) AS lifetime_value,
    o.first_order_date,
    o.last_order_date,
    CASE 
        WHEN COALESCE(o.lifetime_value, 0) >= 1000 THEN 'VIP Gold'
        WHEN COALESCE(o.lifetime_value, 0) >= 500 THEN 'Silver'
        ELSE 'Standard'
    END AS customer_tier
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
