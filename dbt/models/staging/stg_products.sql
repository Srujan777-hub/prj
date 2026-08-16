-- Staging Model: STG_PRODUCTS

WITH raw_prod AS (
    SELECT * FROM {{ source('raw', 'products') }}
)

SELECT 
    CAST(product_id AS INT) AS product_id,
    TRIM(product_name) AS product_name,
    TRIM(category) AS category,
    TRIM(subcategory) AS subcategory,
    TRIM(brand) AS brand,
    CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
    CAST(unit_cost AS DECIMAL(12,2)) AS unit_cost
FROM raw_prod
