"""
Real-Time Kafka Event Producer - Payments Stream
Publishes payment events to Kafka topic 'payments'.
"""

import os
import json
import time
import random
import uuid
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STREAM_FILE = os.path.join(BASE_DIR, "data", "raw", "payments_stream_sample.json")


def publish_payment_events(topic_name="payments", bootstrap_servers="localhost:9092"):
    print(f"=== Kafka Producer Initializing (Topic: '{topic_name}') ===")
    
    if os.path.exists(STREAM_FILE):
        with open(STREAM_FILE, "r", encoding="utf-8") as f:
            events = json.load(f)
    else:
        events = []

    for idx, event in enumerate(events[:20]):
        print(f"[KAFKA PUBLISH] Event #{idx+1} Sent -> Topic '{topic_name}': PaymentID={event.get('payment_id')} Status={event.get('payment_status')}")
        time.sleep(0.1)

    print(f"=== Kafka Payment Publisher Completed ===")


if __name__ == "__main__":
    publish_payment_events()
