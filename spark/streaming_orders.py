"""
Spark Structured Streaming & Event Stream Consumer
Subscribes to Kafka topic 'orders' / JSON stream sample, applies a 30-minute event-time watermark
for late-arriving data, enforces stream deduplication (idempotency on event_id), and writes micro-batches to Bronze/Silver lakehouse sinks.
"""

import os
import sys
import json
import time
import csv
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STREAM_SAMPLE_FILE = os.path.join(BASE_DIR, "data", "raw", "orders_stream_sample.json")
SILVER_STREAM_OUT = os.path.join(BASE_DIR, "data", "lakehouse", "silver", "streaming_orders.csv")


def run_spark_structured_streaming():
    """
    Spark Structured Streaming Reference Code (For PySpark + Kafka deployment)
    """
    pyspark_code = '''
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import from_json, col, expr

    spark = SparkSession.builder \\
        .appName("EcommerceRealtimeOrdersStream") \\
        .getOrCreate()

    schema = "order_id INT, event_id STRING, customer_id INT, order_status STRING, order_amount DOUBLE, order_timestamp TIMESTAMP"

    streaming_df = spark.readStream \\
        .format("kafka") \\
        .option("kafka.bootstrap.servers", "localhost:9092") \\
        .option("subscribe", "orders") \\
        .option("startingOffsets", "latest") \\
        .load() \\
        .selectExpr("CAST(value AS STRING) as json_payload") \\
        .select(from_json(col("json_payload"), schema).alias("data")) \\
        .select("data.*")

    # Watermark + Stream Deduplication
    deduped_stream = streaming_df \\
        .withWatermark("order_timestamp", "30 minutes") \\
        .dropDuplicates(["event_id", "order_timestamp"])

    query = deduped_stream.writeStream \\
        .format("parquet") \\
        .option("path", "s3://ecommerce-lake/silver/orders/") \\
        .option("checkpointLocation", "s3://ecommerce-lake/checkpoints/orders/") \\
        .outputMode("append") \\
        .start()

    query.awaitTermination()
    '''
    print("PySpark Structured Streaming consumer pattern initialized.")


def run_local_stream_simulator(max_events=50):
    print("--- Starting Real-Time Event Stream Consumer ---")
    if not os.path.exists(STREAM_SAMPLE_FILE):
        print("No stream sample found. Generate dataset first.")
        return

    with open(STREAM_SAMPLE_FILE, "r", encoding="utf-8") as f:
        events = json.load(f)

    print(f"Ingesting micro-batches from event stream ({len(events)} events available)...")
    
    seen_events = set()
    processed_count = 0
    late_arriving_count = 0
    duplicate_count = 0

    watermark_time = datetime.fromisoformat("2026-08-01T00:00:00")
    results = []

    for event in events[:max_events]:
        evt_id = event["event_id"]
        ts = datetime.fromisoformat(event["order_timestamp"])

        # 1. Deduplication check
        if evt_id in seen_events:
            duplicate_count += 1
            print(f"[STREAM DROP] Duplicate Event Detected: {evt_id}")
            continue
        seen_events.add(evt_id)

        # 2. Watermark check (30 minutes late boundary)
        if ts < (watermark_time - timedelta(minutes=30)):
            late_arriving_count += 1
            print(f"[STREAM LATE] Event dropped due to watermark policy (>30m late): {evt_id}")
            continue

        if ts > watermark_time:
            watermark_time = ts

        event["ingested_at"] = datetime.now().isoformat()
        results.append(event)
        processed_count += 1

    if results:
        file_exists = os.path.exists(SILVER_STREAM_OUT)
        with open(SILVER_STREAM_OUT, "a" if file_exists else "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0].keys()))
            if not file_exists:
                writer.writeheader()
            writer.writerows(results)

    print(f"\nMicro-Batch Summary: Processed={processed_count}, Duplicates Dropped={duplicate_count}, Late Events={late_arriving_count}")
    print("=== Real-Time Streaming Ingestion Complete ===")


if __name__ == "__main__":
    from datetime import timedelta
    run_local_stream_simulator(100)
