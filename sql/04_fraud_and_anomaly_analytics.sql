-- ============================================================================
-- SCRIPT 04: Fraud & Anomaly Analytics, Risk Profiling & DLQ Recovery Marts
-- ============================================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE ECOMMERCE_DB;
USE SCHEMA GOLD;

-- ----------------------------------------------------------------------------
-- 1. Create Fact Table: FACT_FRAUD_ALERTS
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS FACT_FRAUD_ALERTS (
    alert_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    customer_id VARCHAR(64) NOT NULL,
    order_amount NUMBER(12, 2),
    order_status VARCHAR(32),
    risk_score NUMBER(5, 2),
    risk_level VARCHAR(20),
    recommended_action VARCHAR(64),
    anomaly_flags VARCHAR(512),
    detected_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- 2. Create Dimension Table: DIM_CUSTOMER_RISK_PROFILE
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS DIM_CUSTOMER_RISK_PROFILE (
    customer_id VARCHAR(64) PRIMARY KEY,
    trust_segment VARCHAR(32),
    total_orders INT,
    total_spend NUMBER(12, 2),
    failed_payments INT,
    cancelled_orders INT,
    last_evaluated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- 3. Top Fraud Vectors Breakdown & Velocity Impact
-- ----------------------------------------------------------------------------
SELECT 
    risk_level,
    recommended_action,
    COUNT(alert_id) AS total_alerts,
    ROUND(SUM(order_amount), 2) AS at_risk_gross_revenue,
    ROUND(AVG(risk_score), 2) AS avg_risk_score
FROM FACT_FRAUD_ALERTS
GROUP BY 1, 2
ORDER BY total_alerts DESC;

-- ----------------------------------------------------------------------------
-- 4. High-Risk Customer Attack Cohort
-- ----------------------------------------------------------------------------
SELECT 
    customer_id,
    COUNT(alert_id) AS fraud_alerts_count,
    ROUND(SUM(order_amount), 2) AS total_flagged_order_value,
    MAX(risk_score) AS peak_risk_score,
    LISTAGG(DISTINCT anomaly_flags, ' | ') AS observed_attack_vectors
FROM FACT_FRAUD_ALERTS
WHERE risk_level IN ('HIGH', 'CRITICAL')
GROUP BY 1
HAVING COUNT(alert_id) >= 2
ORDER BY total_flagged_order_value DESC;

-- ----------------------------------------------------------------------------
-- 5. DLQ Remediation & Salvaged Lakehouse Capital Yield
-- ----------------------------------------------------------------------------
SELECT 
    'AUTOMATED_REMEDIATION_YIELD' AS audit_metric,
    COUNT(order_id) AS salvaged_orders,
    ROUND(SUM(order_amount), 2) AS recovered_capital_usd
FROM ECOMMERCE_DB.SILVER.REMEDIATED_ORDERS;
