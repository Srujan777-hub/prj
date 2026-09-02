-- Data Mart: FACT_FRAUD_ALERTS
-- Enterprise Risk & Anomaly Intelligence Mart

WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),
payments AS (
    SELECT * FROM {{ ref('stg_payments') }}
)

SELECT 
    o.order_id,
    o.customer_id,
    o.order_amount,
    o.order_status,
    p.payment_method,
    p.payment_status,
    o.order_timestamp,
    CASE 
        WHEN o.order_amount > 1500 THEN 'HIGH_VALUE_OUTLIER'
        WHEN p.payment_status = 'FAILED' THEN 'PAYMENT_FAILURE_RISK'
        ELSE 'STANDARD_MONITORING'
    END AS primary_risk_vector,
    CASE 
        WHEN o.order_amount > 1500 AND p.payment_status = 'FAILED' THEN 95.0
        WHEN o.order_amount > 1500 THEN 75.0
        WHEN p.payment_status = 'FAILED' THEN 55.0
        ELSE 15.0
    END AS computed_risk_score,
    CASE 
        WHEN o.order_amount > 1500 AND p.payment_status = 'FAILED' THEN 'CRITICAL'
        WHEN o.order_amount > 1500 THEN 'HIGH'
        WHEN p.payment_status = 'FAILED' THEN 'MEDIUM'
        ELSE 'LOW'
    END AS risk_tier,
    CURRENT_TIMESTAMP AS mart_refreshed_at
FROM orders o
LEFT JOIN payments p ON o.order_id = p.order_id
WHERE o.order_amount > 1000 OR p.payment_status IN ('FAILED', 'DECLINED')
