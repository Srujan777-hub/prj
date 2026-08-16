"""
Watermark & Checkpoint Manager
Tracks high-watermark timestamps and execution state for incremental batch & real-time streaming jobs.
"""

import os
import csv
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_FILE = os.path.join(BASE_DIR, "data", "lakehouse", "watermarks.json")


def get_last_processed_timestamp(pipeline_name):
    if not os.path.exists(CHECKPOINT_FILE):
        return "1970-01-01T00:00:00"
    
    import json
    with open(CHECKPOINT_FILE, "r", encoding="utf-8") as f:
        data = json.load(f)
        return data.get(pipeline_name, "1970-01-01T00:00:00")


def save_last_processed_timestamp(pipeline_name, timestamp_str):
    import json
    data = {}
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            
    data[pipeline_name] = timestamp_str
    with open(CHECKPOINT_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    print(f"High-Watermark updated for '{pipeline_name}': {timestamp_str}")


if __name__ == "__main__":
    ts = get_last_processed_timestamp("orders_streaming")
    print(f"Current High Watermark: {ts}")
    save_last_processed_timestamp("orders_streaming", datetime.now().isoformat())
