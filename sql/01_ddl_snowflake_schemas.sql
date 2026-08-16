-- Snowflake Enterprise DDL Setup
-- Database & Schema Architecture for E-Commerce Data Platform

CREATE DATABASE IF NOT EXISTS ECOMMERCE_DB;
USE DATABASE ECOMMERCE_DB;

-- 1. RAW Schema: Ingestion Landing Zone
CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.RAW;

CREATE OR REPLACE TABLE ECOMMERCE_DB.RAW.ORDERS (
    order_id INT,
    event_id VARCHAR(100),
    customer_id INT,
    order_status VARCHAR(50),
    order_amount NUMBER(12,2),
    discount_amount NUMBER(12,2),
    shipping_state VARCHAR(10),
    order_timestamp TIMESTAMP_NTZ,
    updated_at TIMESTAMP_NTZ,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE ECOMMERCE_DB.RAW.PAYMENTS (
    payment_id INT,
    event_id VARCHAR(100),
    order_id INT,
    payment_method VARCHAR(50),
    payment_status VARCHAR(50),
    amount NUMBER(12,2),
    payment_timestamp TIMESTAMP_NTZ,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE ECOMMERCE_DB.RAW.CUSTOMERS (
    customer_id INT,
    name VARCHAR(255),
    email VARCHAR(255),
    city VARCHAR(100),
    state VARCHAR(50),
    country VARCHAR(50),
    created_at TIMESTAMP_NTZ,
    updated_at TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE ECOMMERCE_DB.RAW.PRODUCTS (
    product_id INT,
    product_name VARCHAR(255),
    category VARCHAR(100),
    subcategory VARCHAR(100),
    brand VARCHAR(100),
    unit_price NUMBER(12,2),
    unit_cost NUMBER(12,2),
    created_at TIMESTAMP_NTZ
);


-- 2. STAGING Schema: Cleaned & Validated Data
CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.STAGING;

CREATE OR REPLACE TABLE ECOMMERCE_DB.STAGING.STG_ORDERS AS
SELECT 
    order_id,
    event_id,
    customer_id,
    UPPER(TRIM(order_status)) AS order_status,
    CAST(order_amount AS NUMBER(12,2)) AS order_amount,
    CAST(discount_amount AS NUMBER(12,2)) AS discount_amount,
    UPPER(TRIM(shipping_state)) AS shipping_state,
    CAST(order_timestamp AS TIMESTAMP_NTZ) AS order_timestamp
FROM ECOMMERCE_DB.RAW.ORDERS
WHERE customer_id IS NOT NULL AND order_amount > 0;

CREATE OR REPLACE TABLE ECOMMERCE_DB.STAGING.STG_CUSTOMERS AS
SELECT 
    customer_id,
    TRIM(name) AS name,
    LOWER(TRIM(email)) AS email,
    UPPER(TRIM(city)) AS city,
    UPPER(TRIM(state)) AS state,
    country,
    created_at
FROM ECOMMERCE_DB.RAW.CUSTOMERS;


-- 3. ANALYTICS Schema: Production Data Marts & Dimensional Star Schema
CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.ANALYTICS;
