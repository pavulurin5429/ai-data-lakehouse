"""
Financial Transactions Kafka Producer.
Generates realistic credit card and wire transfer transactions.
"""
import json
import time
import random
import uuid
import argparse
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

MERCHANT_CATEGORIES = {
    "5411": "Grocery Stores",
    "5912": "Drug Stores",
    "5812": "Eating Places",
    "5541": "Service Stations",
    "5999": "Retail",
    "4111": "Local Transit",
    "5311": "Department Stores",
    "5732": "Electronics",
    "7011": "Hotels",
    "4511": "Airlines",
    "6011": "ATM",
    "5045": "Computers",
    "8099": "Medical Services",
    "7941": "Sports",
    "5947": "Gift Shops",
}

TXN_TYPES = ["purchase", "refund", "wire_transfer", "cash_advance", "balance_transfer"]
CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD", "JPY", "MXN"]
CARD_NETWORKS = ["visa", "mastercard", "amex", "discover"]

ACCOUNT_IDS = [f"ACC{random.randint(10000000, 99999999)}" for _ in range(10000)]
MERCHANT_IDS = [f"MCH{random.randint(100000, 999999)}" for _ in range(2000)]


def generate_transaction(event_time: datetime = None) -> dict:
    if event_time is None:
        event_time = datetime.utcnow()

    txn_type = random.choices(
        TXN_TYPES,
        weights=[75, 10, 8, 4, 3],
    )[0]

    mcc = random.choice(list(MERCHANT_CATEGORIES.keys()))
    is_fraud = random.random() < 0.002  # 0.2% fraud rate
    currency = random.choices(CURRENCIES, weights=[80, 6, 5, 3, 2, 2, 2])[0]

    if currency == "USD":
        amount = round(random.lognormvariate(3.5, 1.2), 2)
    else:
        amount = round(random.lognormvariate(3.5, 1.2) * random.uniform(0.7, 1.4), 2)

    amount = max(0.01, min(amount, 50000.0))

    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": random.choice(ACCOUNT_IDS),
        "merchant_id": random.choice(MERCHANT_IDS),
        "merchant_name": fake.company(),
        "merchant_category_code": mcc,
        "merchant_category_name": MERCHANT_CATEGORIES[mcc],
        "merchant_city": fake.city(),
        "merchant_state": fake.state_abbr(),
        "merchant_country": "US" if random.random() < 0.85 else fake.country_code(),
        "transaction_type": txn_type,
        "amount": amount,
        "currency": currency,
        "card_network": random.choice(CARD_NETWORKS),
        "card_last_four": str(random.randint(1000, 9999)),
        "authorization_code": str(uuid.uuid4())[:8].upper(),
        "is_online": random.random() < 0.35,
        "is_international": random.random() < 0.05,
        "is_recurring": random.random() < 0.12,
        "is_fraud_flag": is_fraud,
        "fraud_score": round(random.uniform(0.85, 0.99), 4) if is_fraud else round(random.uniform(0.0, 0.15), 4),
        "device_fingerprint": str(uuid.uuid4()),
        "ip_address": fake.ipv4() if random.random() < 0.35 else None,
        "channel": random.choices(["pos", "ecommerce", "mobile", "atm", "wire"], weights=[40, 30, 20, 7, 3])[0],
        "status": random.choices(["approved", "declined", "pending", "reversed"], weights=[88, 7, 3, 2])[0],
        "decline_reason": random.choice(["insufficient_funds", "invalid_card", "fraud_suspected", "expired"]) if random.random() < 0.07 else None,
        "event_timestamp": event_time.isoformat(),
        "kafka_partition_key": random.choice(ACCOUNT_IDS[:1000]),
    }


def run_producer(bootstrap_servers: str, topic: str, rate_per_sec: int, duration_sec: int):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
        linger_ms=5,
        batch_size=32768,
    )

    interval = 1.0 / rate_per_sec
    start = time.time()
    sent = 0

    print(f"[Financial Txn Producer] Sending {rate_per_sec} events/sec to {topic}")

    try:
        while True:
            if duration_sec > 0 and (time.time() - start) > duration_sec:
                break

            txn = generate_transaction()
            producer.send(topic, key=txn["kafka_partition_key"], value=txn)
            sent += 1

            if sent % 1000 == 0:
                elapsed = time.time() - start
                print(f"  Sent {sent} txns | {sent/elapsed:.1f} events/sec")

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n[Financial Txn Producer] Shutting down...")
    finally:
        producer.flush()
        producer.close()
        print(f"[Financial Txn Producer] Total sent: {sent}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--topic", default="financial.txn.raw")
    parser.add_argument("--rate", type=int, default=200)
    parser.add_argument("--duration", type=int, default=0)
    args = parser.parse_args()

    run_producer(args.brokers, args.topic, args.rate, args.duration)
