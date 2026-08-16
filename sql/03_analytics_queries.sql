-- Executive Analytics Queries (Production Benchmarks)
-- Snowflake / DuckDB SQL Queries powering Executive BI Dashboard & Reporting

-- Query 1: Total Revenue, Total Orders, Average Order Value (AOV), and Completed Order %
SELECT 
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(order_amount) AS total_gross_revenue,
    ROUND(AVG(order_amount), 2) AS average_order_value,
    ROUND(SUM(CASE WHEN order_status = 'COMPLETED' THEN order_amount ELSE 0 END), 2) AS net_completed_revenue,
    ROUND((COUNT(CASE WHEN order_status = 'COMPLETED' THEN 1 END) * 100.0 / COUNT(*)), 2) AS completion_rate_pct
FROM ECOMMERCE_DB.STAGING.STG_ORDERS;

-- Query 2: Daily Sales Trend & Revenue Velocity
SELECT 
    CAST(order_timestamp AS DATE) AS order_date,
    COUNT(DISTINCT order_id) AS daily_orders,
    ROUND(SUM(order_amount), 2) AS daily_revenue,
    ROUND(AVG(order_amount), 2) AS daily_aov
FROM ECOMMERCE_DB.STAGING.STG_ORDERS
GROUP BY 1
ORDER BY order_date ASC;

-- Query 3: Top 10 Performing Products by Gross Revenue
SELECT 
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    SUM(i.quantity) AS total_units_sold,
    ROUND(SUM(i.item_total), 2) AS total_revenue
FROM ECOMMERCE_DB.RAW.ORDER_ITEMS i
JOIN ECOMMERCE_DB.RAW.PRODUCTS p ON i.product_id = p.product_id
GROUP BY 1, 2, 3, 4
ORDER BY total_revenue DESC
LIMIT 10;

-- Query 4: Revenue & Order Distribution by State
SELECT 
    shipping_state,
    COUNT(order_id) AS total_orders,
    ROUND(SUM(order_amount), 2) AS state_revenue
FROM ECOMMERCE_DB.STAGING.STG_ORDERS
GROUP BY shipping_state
ORDER BY state_revenue DESC;

-- Query 5: Payment Method Reconciliation & Failure Rate
SELECT 
    payment_method,
    COUNT(*) AS total_transactions,
    COUNT(CASE WHEN payment_status = 'SUCCESS' THEN 1 END) AS successful_transactions,
    COUNT(CASE WHEN payment_status = 'FAILED' THEN 1 END) AS failed_transactions,
    ROUND((COUNT(CASE WHEN payment_status = 'FAILED' THEN 1 END) * 100.0 / COUNT(*)), 2) AS failure_rate_pct
FROM ECOMMERCE_DB.RAW.PAYMENTS
GROUP BY payment_method
ORDER BY total_transactions DESC;
