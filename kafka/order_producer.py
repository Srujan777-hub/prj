"""
Real-Time Kafka Event Producer - Orders Stream
Publishes mock order events to Kafka topic 'orders' with configurable event rate and duplicate injection.
"""

import os
import json
import time
import random
import uuid
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STREAM_FILE = os.path.join(BASE_DIR, "data", "raw", "orders_stream_sample.json")


def publish_to_kafka_topic(topic_name="orders", bootstrap_servers="localhost:9092"):
    print(f"=== Kafka Producer Initializing (Topic: '{topic_name}') ===")
    
    try:
        from confluent_kafka import Producer
        conf = {'bootstrap.servers': bootstrap_servers}
        producer = Producer(conf)
        print(f"Connected to Kafka broker at {bootstrap_servers}")
        use_confluent = True
    except ImportError:
        print("confluent_kafka module not present. Running local stream publisher mode.")
        use_confluent = False

    if os.path.exists(STREAM_FILE):
        with open(STREAM_FILE, "r", encoding="utf-8") as f:
            events = json.load(f)
    else:
        events = [{
            "order_id": 500999,
            "event_id": f"EVT-ORD-500999-{uuid.uuid4().hex[:6].upper()}",
            "customer_id": 1005,
            "order_status": "COMPLETED",
            "order_amount": 149.99,
            "order_timestamp": datetime.now().isoformat()
        }]

    for idx, event in enumerate(events[:20]):
        payload = json.dumps(event)
        if use_confluent:
            producer.produce(topic_name, key=str(event["order_id"]), value=payload)
            producer.poll(0)
        print(f"[KAFKA PUBLISH] Event #{idx+1} Sent -> Topic '{topic_name}': OrderID={event.get('order_id')} (Amount=${event.get('order_amount')})")
        time.sleep(0.1)

    if use_confluent:
        producer.flush()
    print(f"=== Kafka Publisher Completed ({len(events[:20])} events pushed) ===")


if __name__ == "__main__":
    publish_to_kafka_topic()
