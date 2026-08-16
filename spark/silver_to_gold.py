"""
Silver -> Gold Layer Aggregation Pipeline
Reads cleaned Silver data and produces analytical Gold datasets:
1. Daily Sales Performance
2. Customer Lifetime Value & Segment Metrics
3. Product Category Breakdown
4. Payment Reconciliation & Failure Rates
"""

import os
import csv
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SILVER_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "silver")
GOLD_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "gold")

os.makedirs(GOLD_DIR, exist_ok=True)


def read_csv(file_path):
    records = []
    if os.path.exists(file_path):
        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                records.append(row)
    return records


def write_csv(file_path, records):
    if not records:
        return
    keys = list(records[0].keys())
    with open(file_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        writer.writerows(records)
    print(f"Saved Gold table ({len(records)} rows) to {file_path}")


def run_silver_to_gold():
    print("--- Running Silver -> Gold Pipeline ---")
    
    orders = read_csv(os.path.join(SILVER_DIR, "orders.csv"))
    payments = read_csv(os.path.join(SILVER_DIR, "payments.csv"))
    customers = read_csv(os.path.join(SILVER_DIR, "customers.csv"))
    products = read_csv(os.path.join(SILVER_DIR, "products.csv"))
    order_items = read_csv(os.path.join(SILVER_DIR, "order_items.csv"))

    # 1. Daily Sales Gold Table
    daily_sales = {}
    for o in orders:
        dt_str = o.get("order_timestamp", "")[:10]
        if not dt_str:
            continue
        amt = float(o.get("order_amount", 0))
        status = o.get("order_status", "UNKNOWN")

        if dt_str not in daily_sales:
            daily_sales[dt_str] = {
                "order_date": dt_str,
                "total_revenue": 0.0,
                "total_orders": 0,
                "completed_orders": 0,
                "cancelled_orders": 0
            }
        
        daily_sales[dt_str]["total_orders"] += 1
        if status == "COMPLETED":
            daily_sales[dt_str]["total_revenue"] += amt
            daily_sales[dt_str]["completed_orders"] += 1
        elif status == "CANCELLED":
            daily_sales[dt_str]["cancelled_orders"] += 1

    daily_sales_list = []
    for dt, m in sorted(daily_sales.items()):
        revenue = round(m["total_revenue"], 2)
        tot_ord = m["total_orders"]
        m["total_revenue"] = revenue
        m["avg_order_value"] = round(revenue / tot_ord, 2) if tot_ord > 0 else 0.0
        daily_sales_list.append(m)

    write_csv(os.path.join(GOLD_DIR, "daily_sales.csv"), daily_sales_list)

    # 2. Customer Metrics Gold Table
    cust_map = {c["customer_id"]: c for c in customers}
    cust_metrics = {}
    
    for o in orders:
        cid = o.get("customer_id")
        if not cid:
            continue
        amt = float(o.get("order_amount", 0))
        ts = o.get("order_timestamp", "")

        if cid not in cust_metrics:
            c_info = cust_map.get(cid, {})
            cust_metrics[cid] = {
                "customer_id": cid,
                "name": c_info.get("name", "Unknown"),
                "state": c_info.get("state", "N/A"),
                "total_orders": 0,
                "lifetime_value": 0.0,
                "first_order_date": ts,
                "last_order_date": ts,
                "customer_tier": "Standard"
            }

        cust_metrics[cid]["total_orders"] += 1
        cust_metrics[cid]["lifetime_value"] += amt
        if ts < cust_metrics[cid]["first_order_date"]:
            cust_metrics[cid]["first_order_date"] = ts
        if ts > cust_metrics[cid]["last_order_date"]:
            cust_metrics[cid]["last_order_date"] = ts

    cust_metrics_list = []
    for cid, cm in cust_metrics.items():
        ltv = round(cm["lifetime_value"], 2)
        cm["lifetime_value"] = ltv
        if ltv > 1000:
            cm["customer_tier"] = "VIP Gold"
        elif ltv > 500:
            cm["customer_tier"] = "Silver"
        cust_metrics_list.append(cm)

    write_csv(os.path.join(GOLD_DIR, "customer_metrics.csv"), cust_metrics_list)

    # 3. Product Metrics Gold Table
    prod_map = {p["product_id"]: p for p in products}
    prod_metrics = {}

    for item in order_items:
        pid = item.get("product_id")
        qty = int(item.get("quantity", 0))
        tot = float(item.get("item_total", 0))

        if pid not in prod_metrics:
            p_info = prod_map.get(pid, {})
            prod_metrics[pid] = {
                "product_id": pid,
                "product_name": p_info.get("product_name", "Unknown"),
                "category": p_info.get("category", "General"),
                "brand": p_info.get("brand", "Generic"),
                "total_units_sold": 0,
                "gross_revenue": 0.0
            }

        prod_metrics[pid]["total_units_sold"] += qty
        prod_metrics[pid]["gross_revenue"] += tot

    prod_metrics_list = []
    for pid, pm in prod_metrics.items():
        pm["gross_revenue"] = round(pm["gross_revenue"], 2)
        prod_metrics_list.append(pm)

    write_csv(os.path.join(GOLD_DIR, "product_metrics.csv"), prod_metrics_list)

    # 4. Payment Reconciliation Gold Table
    pay_recon = {}
    for p in payments:
        pm = p.get("payment_method", "OTHER")
        st = p.get("payment_status", "UNKNOWN")

        if pm not in pay_recon:
            pay_recon[pm] = {
                "payment_method": pm,
                "total_transactions": 0,
                "successful_transactions": 0,
                "failed_transactions": 0,
                "failure_rate_pct": 0.0
            }

        pay_recon[pm]["total_transactions"] += 1
        if st == "SUCCESS":
            pay_recon[pm]["successful_transactions"] += 1
        elif st == "FAILED":
            pay_recon[pm]["failed_transactions"] += 1

    pay_recon_list = []
    for pm, pr in pay_recon.items():
        tot = pr["total_transactions"]
        failed = pr["failed_transactions"]
        pr["failure_rate_pct"] = round((failed / tot) * 100, 2) if tot > 0 else 0.0
        pay_recon_list.append(pr)

    write_csv(os.path.join(GOLD_DIR, "payment_reconciliation.csv"), pay_recon_list)
    print("=== Silver -> Gold Pipeline Successfully Completed ===")


if __name__ == "__main__":
    run_silver_to_gold()
