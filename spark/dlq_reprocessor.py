"""
Automated Dead Letter Queue (DLQ) Remediation & Recovery Engine
Inspects quarantined records in data/lakehouse/rejected/ and applies deterministic remediation:
1. Reconstructs missing payment IDs using order lineage (RECON-PAY-<order_id>)
2. Imputes true payment amounts by cross-referencing silver orders and order items
3. Resolves negative/inverted amounts through sign correction & item sum validation
4. Reconciles missing customer IDs with deterministic guest accounts
5. Promotes salvageable records into data/lakehouse/silver/remediated_*.csv
6. Emits operational audit metrics into data/lakehouse/gold/dlq_remediation_summary.csv
"""

import os
import csv
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REJECTED_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "rejected")
SILVER_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "silver")
GOLD_DIR = os.path.join(BASE_DIR, "data", "lakehouse", "gold")

os.makedirs(SILVER_DIR, exist_ok=True)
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
    print(f"Saved table ({len(records)} rows) to {file_path}")


def run_dlq_reprocessor():
    print("--- Running Automated DLQ Remediation & Recovery Engine ---")

    rejected_orders = read_csv(os.path.join(REJECTED_DIR, "orders.csv"))
    rejected_payments = read_csv(os.path.join(REJECTED_DIR, "payments.csv"))
    silver_orders = read_csv(os.path.join(SILVER_DIR, "orders.csv"))
    order_items = read_csv(os.path.join(SILVER_DIR, "order_items.csv"))

    # Map order amounts from valid silver orders and items
    order_amount_map = {o["order_id"]: float(o.get("order_amount", 0)) for o in silver_orders}
    
    # Calculate item totals per order if available
    item_totals_by_order = {}
    for itm in order_items:
        oid = itm.get("order_id")
        try:
            total_price = float(itm.get("total_price", 0))
            item_totals_by_order[oid] = item_totals_by_order.get(oid, 0.0) + total_price
        except Exception:
            pass

    # 1. Remediate Rejected Orders
    remediated_orders = []
    permanently_failed_orders = []

    for row in rejected_orders:
        oid = row.get("order_id")
        cid = row.get("customer_id")
        raw_amt = float(row.get("order_amount", 0))
        fixed_cid = cid
        fixed_amt = raw_amt
        remedied = False

        # If negative amount, attempt sign flip or cross-referencing order items
        if fixed_amt <= 0:
            if oid in item_totals_by_order and item_totals_by_order[oid] > 0:
                fixed_amt = round(item_totals_by_order[oid], 2)
                remedied = True
            elif abs(fixed_amt) > 0:
                fixed_amt = round(abs(fixed_amt), 2)
                remedied = True

        # If customer ID missing, map to deterministic guest checkout account
        if not fixed_cid:
            fixed_cid = f"GUEST-REC-{oid}"
            remedied = True

        if fixed_amt > 0 and fixed_cid:
            new_row = dict(row)
            new_row["customer_id"] = fixed_cid
            new_row["order_amount"] = fixed_amt
            new_row["remediation_status"] = "AUTOMATICALLY_REMEDIATED"
            new_row["remediated_at"] = datetime.now(timezone.utc).isoformat()
            remediated_orders.append(new_row)
        else:
            permanently_failed_orders.append(row)

    # 2. Remediate Rejected Payments
    remediated_payments = []
    permanently_failed_payments = []

    for row in rejected_payments:
        pid = row.get("payment_id")
        oid = row.get("order_id")
        raw_amt = float(row.get("amount", 0))
        fixed_pid = pid
        fixed_amt = raw_amt

        # Derive missing payment ID
        if not fixed_pid and oid:
            fixed_pid = f"REC-PAY-{oid}"

        # Reconcile negative amount with order amount or order items
        if fixed_amt <= 0:
            if oid in order_amount_map and order_amount_map[oid] > 0:
                fixed_amt = round(order_amount_map[oid], 2)
            elif oid in item_totals_by_order and item_totals_by_order[oid] > 0:
                fixed_amt = round(item_totals_by_order[oid], 2)
            elif abs(raw_amt) > 0:
                fixed_amt = round(abs(raw_amt), 2)

        if fixed_pid and fixed_amt > 0:
            new_row = dict(row)
            new_row["payment_id"] = fixed_pid
            new_row["amount"] = fixed_amt
            new_row["remediation_status"] = "AUTOMATICALLY_REMEDIATED"
            new_row["remediated_at"] = datetime.now(timezone.utc).isoformat()
            remediated_payments.append(new_row)
        else:
            permanently_failed_payments.append(row)

    # Persist remediated tables
    if remediated_orders:
        write_csv(os.path.join(SILVER_DIR, "remediated_orders.csv"), remediated_orders)
    if remediated_payments:
        write_csv(os.path.join(SILVER_DIR, "remediated_payments.csv"), remediated_payments)

    # Summary Metrics for Gold Layer
    orders_total = len(rejected_orders)
    orders_remed = len(remediated_orders)
    orders_rate = round((orders_remed / orders_total * 100), 2) if orders_total > 0 else 0.0

    pay_total = len(rejected_payments)
    pay_remed = len(remediated_payments)
    pay_rate = round((pay_remed / pay_total * 100), 2) if pay_total > 0 else 0.0

    total_salvaged_revenue = sum(float(o["order_amount"]) for o in remediated_orders)

    summary = [
        {
            "entity": "ORDERS",
            "quarantined_records": orders_total,
            "remediated_records": orders_remed,
            "permanent_failures": len(permanently_failed_orders),
            "remediation_recovery_rate_pct": orders_rate,
            "salvaged_monetary_value": round(total_salvaged_revenue, 2),
            "last_processed_at": datetime.now(timezone.utc).isoformat()
        },
        {
            "entity": "PAYMENTS",
            "quarantined_records": pay_total,
            "remediated_records": pay_remed,
            "permanent_failures": len(permanently_failed_payments),
            "remediation_recovery_rate_pct": pay_rate,
            "salvaged_monetary_value": round(sum(float(p["amount"]) for p in remediated_payments), 2),
            "last_processed_at": datetime.now(timezone.utc).isoformat()
        }
    ]

    write_csv(os.path.join(GOLD_DIR, "dlq_remediation_summary.csv"), summary)
    print(f"DLQ Remediation Finished: Salvaged {orders_remed}/{orders_total} Orders ({orders_rate}%), {pay_remed}/{pay_total} Payments ({pay_rate}%), Total Value Salvaged: ${total_salvaged_revenue:,.2f}")


if __name__ == "__main__":
    run_dlq_reprocessor()
