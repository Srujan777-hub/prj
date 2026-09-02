"""
Real-Time Fraud & Anomaly Detection Engine
Processes cleansed Silver orders, payments, and customers to detect:
1. Transaction Velocity Spikes (rapid orders in short time windows)
2. Statistical Value Outliers (Z-score > 3.0 or high ticket anomalies)
3. Payment Failure Bursts (repeated transaction declination / card testing)
4. Account Risk Profiling (synthetic risk scoring & automated remediation recommendation)
Outputs:
- Gold Mart: data/lakehouse/gold/fraud_anomalies.csv
- Streaming Alert Feed: data/lakehouse/gold/security_alerts_feed.json
"""

import os
import csv
import json
import math
from datetime import datetime, timedelta, timezone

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


def run_fraud_and_anomaly_detection():
    print("--- Running Real-Time Fraud & Anomaly Detection Pipeline ---")

    orders = read_csv(os.path.join(SILVER_DIR, "orders.csv"))
    payments = read_csv(os.path.join(SILVER_DIR, "payments.csv"))
    customers = read_csv(os.path.join(SILVER_DIR, "customers.csv"))

    if not orders:
        print("No silver orders available for fraud detection.")
        return

    # Index customer metadata
    customer_map = {c["customer_id"]: c for c in customers}

    # Index payments by order_id
    payment_map = {}
    for p in payments:
        oid = p.get("order_id")
        if oid:
            payment_map.setdefault(oid, []).append(p)

    # 1. Statistical baseline calculations for order amount (Mean and Standard Deviation)
    amounts = [float(o.get("order_amount", 0)) for o in orders if float(o.get("order_amount", 0)) > 0]
    mean_amount = sum(amounts) / len(amounts) if amounts else 100.0
    variance = sum((x - mean_amount) ** 2 for x in amounts) / len(amounts) if amounts else 1.0
    std_dev_amount = math.sqrt(variance) if variance > 0 else 1.0

    outlier_threshold = mean_amount + (3.0 * std_dev_amount)
    print(f"Statistical Baselines: Mean=${mean_amount:.2f}, StdDev=${std_dev_amount:.2f}, Outlier 3-Sigma Threshold=${outlier_threshold:.2f}")

    # 2. Customer Velocity Window Tracking
    # Sort orders chronologically
    sorted_orders = sorted(
        orders,
        key=lambda x: x.get("order_timestamp", "")
    )

    customer_order_timeline = {}
    for o in sorted_orders:
        cid = o.get("customer_id")
        ts_str = o.get("order_timestamp", "")
        if not cid or not ts_str:
            continue
        try:
            ts = datetime.fromisoformat(ts_str.replace("Z", ""))
        except Exception:
            continue
        customer_order_timeline.setdefault(cid, []).append((ts, o))

    anomalies = []
    alert_feed = []
    alert_counter = 1000

    for o in orders:
        oid = o.get("order_id")
        cid = o.get("customer_id")
        amount = float(o.get("order_amount", 0))
        status = o.get("order_status", "UNKNOWN")
        ts_str = o.get("order_timestamp", "")

        risk_score = 10.0  # Base standard score
        flag_reasons = []

        # Vector 1: High Value Outlier (Z-score check)
        z_score = (amount - mean_amount) / std_dev_amount if std_dev_amount > 0 else 0
        if amount > outlier_threshold or z_score > 3.0:
            risk_score += 45.0
            flag_reasons.append(f"HIGH_VALUE_OUTLIER (Amount: ${amount:.2f}, Z-Score: {z_score:.2f})")
        elif amount > (mean_amount + 2.0 * std_dev_amount):
            risk_score += 20.0
            flag_reasons.append(f"ELEVATED_VALUE (Amount: ${amount:.2f})")

        # Vector 2: Velocity Spikes (Multiple orders in under 30 minutes)
        if cid in customer_order_timeline and ts_str:
            try:
                curr_ts = datetime.fromisoformat(ts_str.replace("Z", ""))
                timeline = customer_order_timeline[cid]
                recent_orders = [
                    prior_o for prior_ts, prior_o in timeline
                    if timedelta(seconds=0) <= (curr_ts - prior_ts) <= timedelta(minutes=30)
                ]
                if len(recent_orders) >= 4:
                    risk_score += 40.0
                    flag_reasons.append(f"VELOCITY_BURST ({len(recent_orders)} orders in 30 mins)")
                elif len(recent_orders) >= 2:
                    risk_score += 15.0
                    flag_reasons.append(f"RAPID_REPEAT_ORDER ({len(recent_orders)} orders in 30 mins)")
            except Exception:
                pass

        # Vector 3: Payment Failure / Retry Bursts
        order_payments = payment_map.get(oid, [])
        failed_payments = [p for p in order_payments if p.get("payment_status") in ("FAILED", "DECLINED")]
        if len(failed_payments) >= 2:
            risk_score += 35.0
            flag_reasons.append(f"PAYMENT_RETRY_ABUSE ({len(failed_payments)} failures)")
        elif len(failed_payments) == 1:
            risk_score += 10.0
            flag_reasons.append("INITIAL_PAYMENT_FAILURE")

        # Vector 4: High-Risk Profile Patterns
        cust = customer_map.get(cid, {})
        email = cust.get("email", "")
        if any(prov in email for prov in ["tempmail.com", "fakeinbox.org", "throwaway.io"]):
            risk_score += 30.0
            flag_reasons.append("DISPOSABLE_EMAIL_DOMAIN")

        # Cap risk score at 100
        risk_score = min(100.0, risk_score)

        # Classify Risk Level and Action
        if risk_score >= 80.0:
            risk_level = "CRITICAL"
            action = "BLOCK_TRANSACTION"
        elif risk_score >= 60.0:
            risk_level = "HIGH"
            action = "MANUAL_FRAUD_REVIEW"
        elif risk_score >= 35.0:
            risk_level = "MEDIUM"
            action = "CHALLENGE_2FA_AUTH"
        else:
            risk_level = "LOW"
            action = "AUTO_APPROVE"

        # If risk is elevated, capture into Gold anomalies table
        if risk_score >= 35.0:
            alert_counter += 1
            alert_id = f"ALT-FRD-{alert_counter}"
            record = {
                "alert_id": alert_id,
                "order_id": oid,
                "customer_id": cid,
                "order_amount": round(amount, 2),
                "order_status": status,
                "risk_score": round(risk_score, 1),
                "risk_level": risk_level,
                "recommended_action": action,
                "anomaly_flags": " | ".join(flag_reasons),
                "detected_at": ts_str or datetime.now(timezone.utc).isoformat()
            }
            anomalies.append(record)

            # JSON Alert payload for event streaming dispatcher
            alert_feed.append({
                "alert_id": alert_id,
                "event_type": "SECURITY_FRAUD_ALERT",
                "severity": risk_level,
                "order_id": oid,
                "customer_id": cid,
                "risk_score": round(risk_score, 1),
                "action": action,
                "reasons": flag_reasons,
                "timestamp": ts_str or datetime.now(timezone.utc).isoformat()
            })

    # Persist Gold table
    write_csv(os.path.join(GOLD_DIR, "fraud_anomalies.csv"), anomalies)

    # Persist Real-time alerts feed (JSON)
    alerts_file = os.path.join(GOLD_DIR, "security_alerts_feed.json")
    with open(alerts_file, "w", encoding="utf-8") as f:
        json.dump(alert_feed, f, indent=2)
    print(f"Generated {len(alert_feed)} active fraud alerts in {alerts_file}")

    # Summary Telemetry
    critical_cnt = sum(1 for a in anomalies if a["risk_level"] == "CRITICAL")
    high_cnt = sum(1 for a in anomalies if a["risk_level"] == "HIGH")
    medium_cnt = sum(1 for a in anomalies if a["risk_level"] == "MEDIUM")
    print(f"Fraud Detection Summary: Critical={critical_cnt}, High={high_cnt}, Medium={medium_cnt}, Total Flagged={len(anomalies)}")


if __name__ == "__main__":
    run_fraud_and_anomaly_detection()
