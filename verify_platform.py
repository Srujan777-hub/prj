"""
End-to-End Platform Verification Test Suite
Executes and validates all platform components:
1. Synthetic Data Generator
2. Bronze to Silver Cleaning & DLQ Quarantine Pipeline
3. Silver to Gold KPI Aggregations Pipeline
4. Real-Time Streaming Consumer Simulator
5. Audit & Watermark State Control Manager
"""

import os
import sys
import subprocess

PYTHON_EXE = sys.executable

def run_step(step_name, command_args):
    print(f"\n==========================================")
    print(f"RUNNING STEP: {step_name}")
    print(f"==========================================")
    cmd = [PYTHON_EXE] + command_args
    res = subprocess.run(cmd, capture_output=True, text=True)
    print(res.stdout)
    if res.stderr:
        print("STDERR / WARNINGS:")
        print(res.stderr)
    if res.returncode != 0:
        print(f"FAILED: Step '{step_name}' exited with status code {res.returncode}")
        sys.exit(res.returncode)
    else:
        print(f"PASSED: Step '{step_name}' successfully completed!")


if __name__ == "__main__":
    print("=== STARTING FULL PLATFORM VERIFICATION TEST SUITE ===")
    
    run_step("1. Synthetic Data Generator", ["data_generator/generate_dataset.py"])
    run_step("2. Bronze -> Silver Medallion ETL", ["spark/bronze_to_silver.py"])
    run_step("3. Silver -> Gold Analytics Aggregations", ["spark/silver_to_gold.py"])
    run_step("4. Real-Time Streaming Ingestion & Watermarking", ["spark/streaming_orders.py"])
    run_step("5. High-Watermark Checkpoint Manager", ["spark/checkpoint_manager.py"])
    run_step("6. Real-Time Fraud & Anomaly Detection", ["spark/anomaly_fraud_detector.py"])
    run_step("7. Automated DLQ Remediation & Recovery", ["spark/dlq_reprocessor.py"])
    run_step("8. Data Quality Circuit Breaker & Observability Gate", ["spark/data_quality_gates.py"])
    
    print("\n==========================================")
    print("ALL PLATFORM PIPELINES VERIFIED & OPERATIONAL!")
    print("==========================================")
