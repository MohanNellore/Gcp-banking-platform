import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

# =====================================================
# CONFIG
# =====================================================
PROJECT_ID = "personalproject051026" # replace with your GCP project ID
TOPIC_ID = "banking-topic"

EVENTS_PER_SECOND = 2   # control load (TPS)
RUN_FOREVER = True      # set False for testing

# =====================================================
# PUBSUB CLIENT
# =====================================================
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

# =====================================================
# SAMPLE MASTER DATA (SIMULATION)
# =====================================================
CHANNELS = ["ATM", "UPI", "CARD", "NETBANKING"]
MERCHANTS = ["AMAZON", "FLIPKART", "SWIGGY", "ZOMATO", "IRCTC"]
STATUSES = ["SUCCESS", "FAILED"]
CURRENCY = "INR"


def generate_transaction_event():
    return {
        "event_id": f"evt_{uuid.uuid4().hex[:8]}",
        "transaction_id": f"txn_{uuid.uuid4().hex[:10]}",
        "account_id": random.randint(10001, 11000),
        "customer_id": random.randint(1, 500),
        "transaction_type": random.choice(["DEBIT", "CREDIT"]),
        "channel": random.choice(CHANNELS),
        "amount": round(random.uniform(10, 50000), 2),
        "currency": CURRENCY,
        "merchant": random.choice(MERCHANTS),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "status": random.choices(STATUSES, weights=[90, 10])[0],
    }


def publish_events():
    print("Starting Banking Transaction Producer" )
    while True:
        event = generate_transaction_event()
        message_json = json.dumps(event).encode("utf-8")
        
        future = publisher.publish(topic_path, message_json)
        print(f"Published event: {event['transaction_id']}")
        
        time.sleep(1 / EVENTS_PER_SECOND)
        
        if not RUN_FOREVER:
            break

if __name__ == "__main__":
    
    publish_events()