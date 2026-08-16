-- Data Mart: DIM_PRODUCT

WITH products AS (
    SELECT * FROM {{ ref('stg_products') }}
)

SELECT 
    product_id,
    product_name,
    category,
    subcategory,
    brand,
    unit_price,
    unit_cost,
    (unit_price - unit_cost) AS profit_margin,
    ROUND(((unit_price - unit_cost) / unit_price) * 100, 2) AS profit_margin_pct
FROM products
