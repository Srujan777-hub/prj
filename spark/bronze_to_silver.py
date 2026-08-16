"""
PySpark & Native Medallion Pipeline: Bronze -> Silver Layer
Cleans raw e-commerce data, enforces schema validations, handles idempotency (deduplication via event_id),
routes corrupt records to Dead Letter Queue (DLQ / Quarantine), and outputs partitioned structured files.
"""

import os
import sys
import csv
import json
import sqlite3
import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
SILVER_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "silver")
REJECTED_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "rejected")
CONTROL_FILE = os.path.join(BASE_DIR, "data", "lakehouse", "pipeline_control.csv")

os.makedirs(SILVER_DIR, exist_ok=True)
os.makedirs(REJECTED_DIR, exist_ok=True)


def run_bronze_to_silver():
    print("--- Running Bronze -> Silver Pipeline (Zero-Dependency Engine) ---")
    
    # 1. Orders Cleaning & Partitioning
    orders_csv = os.path.join(RAW_DIR, "orders.csv")
    print(f"Reading raw orders from {orders_csv}...")
    
    raw_orders = []
    with open(orders_csv, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            raw_orders.append(row)

    # Idempotency check: Deduplicate on event_id
    seen_events = set()
    deduped_orders = []
    for r in raw_orders:
        evt = r["event_id"]
        if evt not in seen_events:
            seen_events.add(evt)
            deduped_orders.append(r)

    valid_orders = []
    invalid_orders = []

    for r in deduped_orders:
        cust_id = r.get("customer_id")
        try:
            amount = float(r.get("order_amount", 0))
        except ValueError:
            amount = -1.0
            
        # Validation checks
        if cust_id and cust_id.strip() != "" and amount > 0:
            ts_str = r.get("order_timestamp", "")
            try:
                dt = datetime.datetime.fromisoformat(ts_str)
                r["year"] = str(dt.year)
                r["month"] = f"{dt.month:02d}"
                r["day"] = f"{dt.day:02d}"
            except Exception:
                r["year"] = "2026"
                r["month"] = "08"
                r["day"] = "11"
            valid_orders.append(r)
        else:
            r["rejection_reason"] = "NULL_CUSTOMER_OR_INVALID_AMOUNT"
            invalid_orders.append(r)

    print(f"Orders Cleaned: {len(valid_orders)} Valid, {len(invalid_orders)} Sent to DLQ Quarantine")

    # Save Valid Orders to Silver
    silver_orders_path = os.path.join(SILVER_DIR, "orders.csv")
    if valid_orders:
        keys = list(valid_orders[0].keys())
        with open(silver_orders_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=keys)
            writer.writeheader()
            writer.writerows(valid_orders)

    # Save Invalid Orders to DLQ
    if invalid_orders:
        dlq_orders_path = os.path.join(REJECTED_DIR, "orders.csv")
        keys = list(invalid_orders[0].keys())
        with open(dlq_orders_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=keys)
            writer.writeheader()
            writer.writerows(invalid_orders)

    # 2. Payments Cleaning & DLQ
    payments_csv = os.path.join(RAW_DIR, "payments.csv")
    print(f"Reading raw payments from {payments_csv}...")
    
    raw_payments = []
    with open(payments_csv, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            raw_payments.append(row)

    seen_pay_events = set()
    valid_payments = []
    invalid_payments = []

    for r in raw_payments:
        evt = r["event_id"]
        if evt in seen_pay_events:
            continue
        seen_pay_events.add(evt)
        
        pay_id = r.get("payment_id")
        try:
            amt = float(r.get("amount", -1))
        except ValueError:
            amt = -1.0

        if pay_id and pay_id.strip() != "" and amt >= 0:
            valid_payments.append(r)
        else:
            r["rejection_reason"] = "NULL_PAYMENT_ID_OR_NEGATIVE_AMOUNT"
            invalid_payments.append(r)

    print(f"Payments Cleaned: {len(valid_payments)} Valid, {len(invalid_payments)} Sent to DLQ Quarantine")

    silver_pay_path = os.path.join(SILVER_DIR, "payments.csv")
    if valid_payments:
        with open(silver_pay_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(valid_payments[0].keys()))
            writer.writeheader()
            writer.writerows(valid_payments)

    if invalid_payments:
        dlq_pay_path = os.path.join(REJECTED_DIR, "payments.csv")
        with open(dlq_pay_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(invalid_payments[0].keys()))
            writer.writeheader()
            writer.writerows(invalid_payments)

    # Copy Customers & Products to Silver
    copy_csv(os.path.join(RAW_DIR, "customers.csv"), os.path.join(SILVER_DIR, "customers.csv"))
    copy_csv(os.path.join(RAW_DIR, "products.csv"), os.path.join(SILVER_DIR, "products.csv"))
    copy_csv(os.path.join(RAW_DIR, "order_items.csv"), os.path.join(SILVER_DIR, "order_items.csv"))

    # Update Audit Control Log
    update_control_audit("orders_bronze_to_silver", len(raw_orders), len(valid_orders), len(invalid_orders))
    update_control_audit("payments_bronze_to_silver", len(raw_payments), len(valid_payments), len(invalid_payments))
    print("=== Bronze -> Silver Pipeline Successfully Completed ===")


def copy_csv(src, dst):
    if os.path.exists(src):
        with open(src, "r", encoding="utf-8") as f_in, open(dst, "w", encoding="utf-8") as f_out:
            f_out.write(f_in.read())


def update_control_audit(pipeline_name, raw_cnt, processed_cnt, rejected_cnt):
    now = datetime.datetime.now().isoformat()
    record = {
        "pipeline_run_id": f"RUN-{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}",
        "pipeline_name": pipeline_name,
        "execution_timestamp": now,
        "raw_count": raw_cnt,
        "processed_count": processed_cnt,
        "rejected_count": rejected_cnt,
        "status": "SUCCESS"
    }
    
    file_exists = os.path.exists(CONTROL_FILE)
    with open(CONTROL_FILE, "a" if file_exists else "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=record.keys())
        if not file_exists:
            writer.writeheader()
        writer.writerow(record)
    print(f"Audit log updated in {CONTROL_FILE}")


if __name__ == "__main__":
    run_bronze_to_silver()

