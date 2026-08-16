# Star Schema Data Model & Data Dictionary

## Architectural Overview
The analytical data warehouse follows a **Kimball Star Schema** pattern optimized for high-performance OLAP queries in Snowflake and DuckDB.

---

## Entity Relationship Diagram (ERD)

```
        +-------------------+
        |   DIM_CUSTOMER    |
        +-------------------+
        | customer_key (PK) |<--------+
        | customer_id (NK)  |         |
        | customer_name     |         |
        | city, state       |         |
        | customer_tier     |         |
        +-------------------+         |
                                      |
        +-------------------+         |          +-------------------+
        |    DIM_PRODUCT    |         |          |     DIM_DATE      |
        +-------------------+         |          +-------------------+
        | product_key (PK)  |<----+   |   +----->| date_key (PK)     |
        | product_id (NK)   |     |   |   |      | full_date         |
        | product_name      |     |   |   |      | year, month, day  |
        | category, brand   |     |   |   |      +-------------------+
        +-------------------+     |   |   |
                                  |   |   |
                            +-----------------------+
                            |      FACT_ORDERS      |
                            +-----------------------+
                            | fact_order_id (PK)    |
                            | order_id (NK)         |
                            | event_id (IDEMPOTENT) |
                            | customer_key (FK)     |
                            | product_key (FK)      |
                            | date_key (FK)         |
                            | shipping_state        |
                            | order_status          |
                            | gross_revenue         |
                            | discount_amount       |
                            | net_revenue           |
                            +-----------------------+
```

---

## Data Dictionary

### 1. `FACT_ORDERS` (Fact Table)
- `fact_order_id` (INTEGER, Primary Key): Surrogate auto-incrementing key.
- `order_id` (INTEGER, Natural Key): Natural order identifier.
- `event_id` (VARCHAR): Unique event identifier (`EVT-ORD-50001-ABC123`) used for idempotent stream deduplication.
- `customer_key` (INTEGER, Foreign Key): References `DIM_CUSTOMER`.
- `product_key` (INTEGER, Foreign Key): References `DIM_PRODUCT`.
- `date_key` (INTEGER, Foreign Key): Key in YYYYMMDD format referencing `DIM_DATE`.
- `gross_revenue` (DECIMAL(12,2)): Order monetary amount before discounts.
- `discount_amount` (DECIMAL(12,2)): Discount subtracted.
- `net_revenue` (DECIMAL(12,2)): Final revenue recognized.

### 2. `DIM_CUSTOMER` (Dimension Table)
- `customer_key` (INTEGER, Primary Key): Surrogate key.
- `customer_id` (INTEGER, Natural Key): Natural customer ID.
- `customer_name` (VARCHAR): Full name.
- `customer_tier` (VARCHAR): Segment classification (`VIP Gold` > $1000, `Silver` > $500, `Standard`).

### 3. `DIM_PRODUCT` (Dimension Table)
- `product_key` (INTEGER, Primary Key): Surrogate key.
- `product_id` (INTEGER, Natural Key): Natural product ID.
- `product_name` (VARCHAR): Full product title.
- `category` (VARCHAR): High-level category (Electronics, Apparel, etc.).
- `profit_margin_pct` (DECIMAL(5,2)): Calculated gross profit margin percentage.
