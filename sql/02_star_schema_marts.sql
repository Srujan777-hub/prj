-- Star Schema Data Mart DDL (Snowflake / DuckDB Data Warehouse)
-- Dimensional Architecture for High-Performance OLAP Analytics

USE DATABASE ECOMMERCE_DB;
USE SCHEMA ANALYTICS;

-- 1. DIM_CUSTOMER (Type-1 Slowly Changing Dimension)
CREATE OR REPLACE TABLE DIM_CUSTOMER (
    customer_key INT AUTOINCREMENT PRIMARY KEY,
    customer_id INT UNIQUE NOT NULL,
    customer_name VARCHAR(255),
    email VARCHAR(255),
    city VARCHAR(100),
    state VARCHAR(50),
    country VARCHAR(50),
    customer_segment VARCHAR(50),
    effective_start_date DATE
);

-- 2. DIM_PRODUCT
CREATE OR REPLACE TABLE DIM_PRODUCT (
    product_key INT AUTOINCREMENT PRIMARY KEY,
    product_id INT UNIQUE NOT NULL,
    product_name VARCHAR(255),
    category VARCHAR(100),
    subcategory VARCHAR(100),
    brand VARCHAR(100),
    unit_price NUMBER(12,2),
    profit_margin_pct NUMBER(5,2)
);

-- 3. DIM_DATE
CREATE OR REPLACE TABLE DIM_DATE (
    date_key INT PRIMARY KEY, -- Format YYYYMMDD
    full_date DATE,
    day_of_week VARCHAR(15),
    day_number_in_month INT,
    month_name VARCHAR(15),
    month_number INT,
    quarter INT,
    year INT,
    is_weekend BOOLEAN
);

-- 4. DIM_PAYMENT
CREATE OR REPLACE TABLE DIM_PAYMENT (
    payment_key INT AUTOINCREMENT PRIMARY KEY,
    payment_id INT UNIQUE NOT NULL,
    order_id INT,
    payment_method VARCHAR(50),
    payment_status VARCHAR(50),
    amount NUMBER(12,2)
);

-- 5. FACT_ORDERS (Fact Table)
CREATE OR REPLACE TABLE FACT_ORDERS (
    fact_order_id INT AUTOINCREMENT PRIMARY KEY,
    order_id INT NOT NULL,
    event_id VARCHAR(100) UNIQUE NOT NULL,
    customer_key INT REFERENCES DIM_CUSTOMER(customer_key),
    product_key INT REFERENCES DIM_PRODUCT(product_key),
    date_key INT REFERENCES DIM_DATE(date_key),
    shipping_state VARCHAR(10),
    order_status VARCHAR(50),
    quantity INT,
    unit_price NUMBER(12,2),
    discount_amount NUMBER(12,2),
    gross_revenue NUMBER(12,2),
    net_revenue NUMBER(12,2),
    created_at TIMESTAMP_NTZ
);
