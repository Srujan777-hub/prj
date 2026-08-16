# Senior Data Engineer Interview Guide: Architecture Deep Dive

This document details the core architectural concepts implemented in this project to answer senior-level (5+ years) Data Engineering interview questions.

---

## 1. Idempotency & Stream Deduplication

### **The Question**: *"How do you handle duplicate events produced by Kafka network retries or producer replay?"*

### **Our Design**:
Every event generated at the source includes a globally unique `event_id` (e.g. `EVT-ORD-50001-A9B8C7`).

In PySpark Batch / Structured Streaming:
```python
deduped_df = raw_stream \
    .withWatermark("event_timestamp", "30 minutes") \
    .dropDuplicates(["event_id"])
```

### **Interview Talking Point**:
> *"We designed the pipeline to be strictly **idempotent**. Even if Kafka redelivers the exact same message three times due to network acknowledgements failing, our stream state store drops duplicates based on the `event_id` and timestamp watermark, ensuring our financial revenue metrics are never double-counted."*

---

## 2. Late-Arriving Data & Watermarking

### **The Question**: *"How do you handle out-of-order or late-arriving events in real-time streaming?"*

### **Our Design**:
We use a **30-minute event-time watermark**.

### **Interview Talking Point**:
> *"We use event-time processing with a 30-minute watermark. If a customer places an order on their mobile phone at 10:00 AM while going into a tunnel, and Kafka receives it at 10:20 AM, the watermark allows Spark to evaluate the event against the correct 10:00 AM window. Any event arriving older than the 30-minute threshold is dropped to protect state store memory bounds."*

---

## 3. Partition Pruning & Columnar Parquet Storage

### **The Question**: *"How do you optimize S3 query costs and performance for historical queries?"*

### **Our Design**:
- Storage Format: **Parquet** with **Snappy Compression**.
- Partition Layout: `s3://ecommerce-lake/silver/orders/year=2026/month=08/day=11/`

### **Interview Talking Point**:
> *"Instead of CSV, we write Silver and Gold layers in Parquet. Parquet provides columnar compression, metadata statistics (min/max values), and partition pruning. When a downstream query requests orders for August 11th, Spark reads only that single date directory rather than performing a costly full table scan over millions of historical files."*

---

## 4. Dead Letter Queue (DLQ) & Quarantine Architecture

### **The Question**: *"What happens when malformed or corrupt records enter the pipeline?"*

### **Our Design**:
Rather than crashing the pipeline or silently dropping data, invalid records (e.g. negative payments or missing customer IDs) are routed to a quarantine path: `s3://ecommerce-lake/rejected/payments/`.

```
Raw Data -> Validation Filter -> [VALID]   --> Silver Layer -> Gold Layer -> Snowflake
                              -> [INVALID] --> S3 DLQ Quarantine Path -> Data Alert
```

### **Interview Talking Point**:
> *"We enforce strict schema and business rule validations. Valid records proceed down the Medallion pipeline, while malformed records are quarantined in a Dead Letter Queue (DLQ) path. This guarantees zero downtime for our primary analytics pipelines while enabling operational engineers to inspect and replay rejected payloads."*
