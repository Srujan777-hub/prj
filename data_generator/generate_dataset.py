"""
Real-Time E-Commerce Data Generator
Generates production-realistic synthetic datasets for Customers, Products, Orders, Order Items, and Payments.
Includes intentional edge-cases (corrupt payments, duplicate event_ids, null customer_ids, late timestamps)
to demonstrate PySpark deduplication, watermarking, and Dead Letter Queue (DLQ) quarantine handling.
"""

import os
import json
import csv
import random
import uuid
from datetime import datetime, timedelta

try:
    from faker import Faker
    fake = Faker()
except ImportError:
    class MockFaker:
        def name(self):
            firsts = ["John", "Jane", "Alex", "Emily", "Michael", "Sarah", "David", "Jessica"]
            lasts = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Wilson"]
            return f"{random.choice(firsts)} {random.choice(lasts)}"
        def email(self):
            domains = ["gmail.com", "yahoo.com", "outlook.com", "techcorp.io"]
            return f"user{random.randint(1000,9999)}@{random.choice(domains)}"
        def city(self):
            return random.choice(["New York", "Chicago", "Los Angeles", "Austin", "Seattle", "Miami", "Denver", "Boston"])
        def state_abbr(self):
            return random.choice(["NY", "IL", "CA", "TX", "WA", "FL", "CO", "MA"])
    fake = MockFaker()


DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "raw")
os.makedirs(DATA_DIR, exist_ok=True)

CATEGORIES = {
    "Electronics": ["Laptops", "Smartphones", "Headphones", "Monitors", "Keyboards"],
    "Apparel": ["Men's Jackets", "Women's Dresses", "Sneakers", "Jeans", "T-Shirts"],
    "Home & Kitchen": ["Coffee Makers", "Blenders", "Cookware", "Desk Lamps", "Air Purifiers"],
    "Beauty": ["Skincare Sets", "Perfumes", "Hair Dryers", "Makeup Kits", "Sunscreen"],
    "Sports": ["Yoga Mats", "Dumbbells", "Running Shoes", "Bicycles", "Water Bottles"]
}
BRANDS = ["Apex", "Luminary", "Vanguard", "Nexus", "Aura", "Zenith", "Pulse", "Titan"]
ORDER_STATUSES = ["COMPLETED", "COMPLETED", "COMPLETED", "CANCELLED", "REFUNDED", "PENDING"]
PAYMENT_METHODS = ["CREDIT_CARD", "DEBIT_CARD", "PAYPAL", "APPLE_PAY", "CRYPTO"]
PAYMENT_STATUSES = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "PENDING"]


def generate_customers(num_customers=10000):
    print(f"Generating {num_customers} customers...")
    customers = []
    start_date = datetime(2026, 1, 1)
    
    for i in range(1, num_customers + 1):
        created_at = start_date + timedelta(minutes=random.randint(0, 300000))
        customers.append({
            "customer_id": 1000 + i,
            "name": fake.name(),
            "email": fake.email(),
            "city": fake.city(),
            "state": fake.state_abbr(),
            "country": "USA",
            "created_at": created_at.isoformat(),
            "updated_at": (created_at + timedelta(days=random.randint(0, 30))).isoformat()
        })
    
    file_path = os.path.join(DATA_DIR, "customers.csv")
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=customers[0].keys())
        writer.writeheader()
        writer.writerows(customers)
    print(f"Saved {len(customers)} customers to {file_path}")
    return customers


def generate_products(num_products=5000):
    print(f"Generating {num_products} products...")
    products = []
    product_id = 5000
    
    for cat, subcats in CATEGORIES.items():
        for subcat in subcats:
            for _ in range(num_products // 25):
                product_id += 1
                brand = random.choice(BRANDS)
                price = round(random.uniform(9.99, 1499.99), 2)
                cost = round(price * random.uniform(0.4, 0.7), 2)
                products.append({
                    "product_id": product_id,
                    "product_name": f"{brand} {subcat} {random.randint(100, 999)}",
                    "category": cat,
                    "subcategory": subcat,
                    "brand": brand,
                    "unit_price": price,
                    "unit_cost": cost,
                    "created_at": "2026-01-01T00:00:00"
                })
                
    file_path = os.path.join(DATA_DIR, "products.csv")
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=products[0].keys())
        writer.writeheader()
        writer.writerows(products)
    print(f"Saved {len(products)} products to {file_path}")
    return products


def generate_orders_and_payments(customers, products, num_orders=50000):
    print(f"Generating {num_orders} orders, order items, and payments with intentional edge cases...")
    orders = []
    order_items = []
    payments = []
    
    customer_ids = [c["customer_id"] for c in customers]
    product_dict = {p["product_id"]: p["unit_price"] for p in products}
    product_ids = list(product_dict.keys())
    
    base_time = datetime(2026, 8, 1)
    
    order_id_seq = 500001
    item_id_seq = 800001
    payment_id_seq = 900001

    for i in range(1, num_orders + 1):
        order_id = order_id_seq + i
        event_id = f"EVT-ORD-{order_id}-{uuid.uuid4().hex[:6].upper()}"
        
        # 1. Edge Case: 0.5% null customer IDs (for validation testing)
        cust_id = None if (i % 200 == 0) else random.choice(customer_ids)
        
        status = random.choice(ORDER_STATUSES)
        
        # Generate items
        num_items = random.randint(1, 4)
        order_total = 0.0
        for _ in range(num_items):
            item_id_seq += 1
            prod_id = random.choice(product_ids)
            qty = random.randint(1, 3)
            price = product_dict[prod_id]
            item_tot = round(price * qty, 2)
            order_total += item_tot
            
            order_items.append({
                "item_id": item_id_seq,
                "order_id": order_id,
                "product_id": prod_id,
                "quantity": qty,
                "unit_price": price,
                "item_total": item_tot
            })

        order_total = round(order_total, 2)
        
        # 2. Edge Case: 0.2% invalid negative order amount (DLQ trigger)
        if i % 500 == 0:
            order_total = -49.99

        # Random timestamp over August 2026
        timestamp = base_time + timedelta(days=random.randint(0, 10), hours=random.randint(0, 23), minutes=random.randint(0, 59))
        
        orders.append({
            "order_id": order_id,
            "event_id": event_id,
            "customer_id": cust_id,
            "order_status": status,
            "order_amount": order_total,
            "discount_amount": round(order_total * 0.05, 2) if order_total > 100 else 0.0,
            "shipping_state": random.choice(["NY", "IL", "CA", "TX", "WA", "FL", "CO", "MA"]),
            "order_timestamp": timestamp.isoformat(),
            "updated_at": timestamp.isoformat()
        })

        # Generate Payments
        payment_id_seq += 1
        pm_event_id = f"EVT-PAY-{payment_id_seq}-{uuid.uuid4().hex[:6].upper()}"
        pay_status = "SUCCESS" if status == "COMPLETED" else random.choice(PAYMENT_STATUSES)
        
        # 3. Edge Case: Corrupt null payment IDs / negative payments for DLQ testing
        is_corrupt = (i % 250 == 0)
        pay_id = None if is_corrupt else payment_id_seq
        pay_amt = -100.0 if is_corrupt else order_total

        payments.append({
            "payment_id": pay_id,
            "event_id": pm_event_id,
            "order_id": order_id,
            "payment_method": random.choice(PAYMENT_METHODS),
            "payment_status": pay_status,
            "amount": pay_amt,
            "payment_timestamp": (timestamp + timedelta(seconds=random.randint(5, 120))).isoformat()
        })
        
        # 4. Edge Case: 1% Duplicate event injection (Idempotency testing)
        if i % 100 == 0:
            orders.append(orders[-1].copy())

    # Save to disk
    save_csv("orders.csv", orders)
    save_csv("order_items.csv", order_items)
    save_csv("payments.csv", payments)

    # Save streaming JSON events sample for Kafka
    save_json("orders_stream_sample.json", orders[:500])
    save_json("payments_stream_sample.json", payments[:500])


def save_csv(filename, records):
    if not records:
        return
    file_path = os.path.join(DATA_DIR, filename)
    keys = [k for k in records[0].keys() if k is not None]
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        writer.writerows(records)
    print(f"Saved {len(records)} records to {file_path}")


def save_json(filename, records):
    file_path = os.path.join(DATA_DIR, filename)
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)
    print(f"Saved JSON stream sample to {file_path}")


if __name__ == "__main__":
    print("=== STARTING E-COMMERCE DATASET GENERATOR ===")
    custs = generate_customers(10000)
    prods = generate_products(2500)
    generate_orders_and_payments(custs, prods, 20000)
    print("=== DATASET GENERATION COMPLETE ===")
