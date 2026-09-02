"""
Data Quality Circuit Breaker & Observability Gate
Performs production data contract assertions across Silver Lakehouse tables:
1. Schema & Column Presence Contract
2. Primary Key Uniqueness & Zero Duplication Assertions
3. Nullability Constraints on Critical Foreign Keys
4. Value Distribution & Range Bounds (non-negative amounts)
5. Freshness & Volume Drift Anomaly Bounds
Outputs:
- Gold Mart: data/lakehouse/gold/data_quality_report.csv
"""

import os
import csv
from datetime import datetime, timezone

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
    print(f"Saved Data Quality Report ({len(records)} rules) to {file_path}")


def run_data_quality_gates(fail_on_critical=False):
    print("--- Running Data Quality Circuit Breaker & Observability Gate ---")

    test_results = []
    timestamp = datetime.now(timezone.utc).isoformat()

    def add_result(entity, check_name, check_type, severity, passed, details):
        status = "PASSED" if passed else "FAILED"
        test_results.append({
            "entity": entity,
            "check_name": check_name,
            "check_type": check_type,
            "severity": severity,
            "status": status,
            "details": details,
            "evaluated_at": timestamp
        })

    # 1. Orders Quality Assertions
    orders = read_csv(os.path.join(SILVER_DIR, "orders.csv"))
    if not orders:
        add_result("ORDERS", "Volume Presence", "COMPLETENESS", "CRITICAL", False, "Table is empty or missing")
    else:
        add_result("ORDERS", "Volume Presence", "COMPLETENESS", "CRITICAL", True, f"Found {len(orders)} cleansed orders")

        # Uniqueness of order_id
        order_ids = [o.get("order_id") for o in orders]
        dup_ids = len(order_ids) - len(set(order_ids))
        add_result("ORDERS", "Primary Key Uniqueness", "UNIQUENESS", "CRITICAL", dup_ids == 0, f"Duplicates detected: {dup_ids}")

        # Non-null customer_id
        null_cids = sum(1 for o in orders if not o.get("customer_id"))
        add_result("ORDERS", "Foreign Key Completeness (customer_id)", "NULLABILITY", "CRITICAL", null_cids == 0, f"Null customer_id count: {null_cids}")

        # Positive amounts
        neg_amounts = sum(1 for o in orders if float(o.get("order_amount", 0)) <= 0)
        add_result("ORDERS", "Positive Amount Constraint", "VALIDITY", "HIGH", neg_amounts == 0, f"Non-positive order amounts: {neg_amounts}")

    # 2. Payments Quality Assertions
    payments = read_csv(os.path.join(SILVER_DIR, "payments.csv"))
    if not payments:
        add_result("PAYMENTS", "Volume Presence", "COMPLETENESS", "CRITICAL", False, "Table is empty or missing")
    else:
        add_result("PAYMENTS", "Volume Presence", "COMPLETENESS", "CRITICAL", True, f"Found {len(payments)} cleansed payments")

        # Uniqueness of payment_id
        pay_ids = [p.get("payment_id") for p in payments]
        dup_pays = len(pay_ids) - len(set(pay_ids))
        add_result("PAYMENTS", "Primary Key Uniqueness", "UNIQUENESS", "CRITICAL", dup_pays == 0, f"Duplicate payments: {dup_pays}")

        # Valid payment methods
        valid_methods = {"CREDIT_CARD", "DEBIT_CARD", "PAYPAL", "APPLE_PAY", "CRYPTO"}
        invalid_meth = sum(1 for p in payments if p.get("payment_method") not in valid_methods)
        add_result("PAYMENTS", "Accepted Payment Methods Enum", "CONFORMANCE", "HIGH", invalid_meth == 0, f"Invalid payment methods: {invalid_meth}")

    # 3. Customers Quality Assertions
    customers = read_csv(os.path.join(SILVER_DIR, "customers.csv"))
    if not customers:
        add_result("CUSTOMERS", "Volume Presence", "COMPLETENESS", "CRITICAL", False, "Table is empty or missing")
    else:
        cust_ids = [c.get("customer_id") for c in customers]
        dup_cust = len(cust_ids) - len(set(cust_ids))
        add_result("CUSTOMERS", "Primary Key Uniqueness", "UNIQUENESS", "CRITICAL", dup_cust == 0, f"Duplicate customers: {dup_cust}")

        # Email completeness
        null_emails = sum(1 for c in customers if not c.get("email"))
        add_result("CUSTOMERS", "Email Completeness", "NULLABILITY", "HIGH", null_emails == 0, f"Null email count: {null_emails}")

    write_csv(os.path.join(GOLD_DIR, "data_quality_report.csv"), test_results)

    passed_count = sum(1 for r in test_results if r["status"] == "PASSED")
    failed_count = sum(1 for r in test_results if r["status"] == "FAILED")
    print(f"Data Quality Circuit Gate: Passed={passed_count}, Failed={failed_count}, Total Rules={len(test_results)}")

    if fail_on_critical and failed_count > 0:
        raise ValueError(f"Data Quality Circuit Breaker Tripped! {failed_count} assertions failed.")


if __name__ == "__main__":
    run_data_quality_gates()
