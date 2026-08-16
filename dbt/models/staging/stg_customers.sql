-- Staging Model: STG_CUSTOMERS

WITH raw_cust AS (
    SELECT * FROM {{ source('raw', 'customers') }}
)

SELECT 
    CAST(customer_id AS INT) AS customer_id,
    TRIM(name) AS customer_name,
    LOWER(TRIM(email)) AS email,
    TRIM(city) AS city,
    UPPER(TRIM(state)) AS state,
    country,
    CAST(created_at AS TIMESTAMP) AS created_at
FROM raw_cust
