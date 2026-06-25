"""
CMS CCLF Healthcare Claims Kafka Producer.
Generates realistic CMS claims at configurable throughput and streams to Kafka.
"""
import json
import time
import random
import uuid
import argparse
from datetime import datetime, timedelta
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

DIAGNOSIS_CODES = [
    "I10", "E11.9", "J18.9", "N18.3", "F32.9", "K21.0", "M54.5",
    "Z23", "I25.10", "J44.1", "E78.5", "G47.33", "M17.11", "Z87.891",
    "I50.9", "C50.911", "Z12.31", "E03.9", "J06.9", "R05.9",
]

PROCEDURE_CODES = [
    "99213", "99214", "99232", "99283", "71046", "93000", "85025",
    "80053", "36415", "99395", "90471", "96372", "43239", "45378",
    "70553", "74177", "93306", "29881", "27447", "33533",
]

REVENUE_CODES = ["0450", "0730", "0360", "0120", "0270", "0300", "0400"]

CLAIM_TYPES = ["inpatient", "outpatient", "professional", "dme"]

PROVIDER_NPIS = [f"NPI{random.randint(1000000000, 9999999999)}" for _ in range(200)]
MEMBER_IDS = [f"MBR{random.randint(10000000, 99999999)}" for _ in range(5000)]


def generate_claim(event_time: datetime = None) -> dict:
    if event_time is None:
        event_time = datetime.utcnow()

    service_date = event_time - timedelta(days=random.randint(0, 30))
    claim_type = random.choice(CLAIM_TYPES)
    billed = round(random.uniform(50.0, 45000.0), 2)
    allowed = round(billed * random.uniform(0.4, 0.95), 2)
    paid = round(allowed * random.uniform(0.70, 1.0), 2)

    return {
        "claim_id": str(uuid.uuid4()),
        "member_id": random.choice(MEMBER_IDS),
        "claim_type": claim_type,
        "billing_npi": random.choice(PROVIDER_NPIS),
        "rendering_npi": random.choice(PROVIDER_NPIS),
        "service_from_date": service_date.strftime("%Y-%m-%d"),
        "service_to_date": (service_date + timedelta(days=random.randint(0, 5))).strftime("%Y-%m-%d"),
        "diagnosis_codes": random.sample(DIAGNOSIS_CODES, k=random.randint(1, 4)),
        "principal_diagnosis": random.choice(DIAGNOSIS_CODES),
        "procedure_codes": random.sample(PROCEDURE_CODES, k=random.randint(1, 3)),
        "revenue_code": random.choice(REVENUE_CODES) if claim_type in ["inpatient", "outpatient"] else None,
        "billed_amount": billed,
        "allowed_amount": allowed,
        "paid_amount": paid,
        "coinsurance_amount": round((allowed - paid) * random.uniform(0.0, 0.5), 2),
        "deductible_amount": round(random.uniform(0.0, 500.0), 2),
        "place_of_service": str(random.randint(11, 99)),
        "claim_status": random.choices(["paid", "denied", "pending", "reversed"], weights=[70, 15, 10, 5])[0],
        "payer_id": f"PAYER{random.randint(100, 999)}",
        "plan_id": f"PLAN{random.randint(1000, 9999)}",
        "drg_code": f"{random.randint(1, 999):03d}" if claim_type == "inpatient" else None,
        "lob": random.choice(["commercial", "medicare_advantage", "medicaid", "marketplace"]),
        "event_timestamp": event_time.isoformat(),
        "kafka_partition_key": random.choice(MEMBER_IDS[:100]),
    }


def delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")


def run_producer(bootstrap_servers: str, topic: str, rate_per_sec: int, duration_sec: int):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
        linger_ms=10,
        batch_size=16384,
    )

    interval = 1.0 / rate_per_sec
    start = time.time()
    sent = 0

    print(f"[CMS Claims Producer] Sending {rate_per_sec} events/sec to {topic}")

    try:
        while True:
            if duration_sec > 0 and (time.time() - start) > duration_sec:
                break

            claim = generate_claim()
            producer.send(
                topic,
                key=claim["kafka_partition_key"],
                value=claim,
            )
            sent += 1

            if sent % 1000 == 0:
                elapsed = time.time() - start
                print(f"  Sent {sent} claims | {sent/elapsed:.1f} events/sec | elapsed: {elapsed:.1f}s")

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n[CMS Claims Producer] Shutting down...")
    finally:
        producer.flush()
        producer.close()
        print(f"[CMS Claims Producer] Total sent: {sent}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="cms.claims.raw")
    parser.add_argument("--rate", type=int, default=100, help="Events per second")
    parser.add_argument("--duration", type=int, default=0, help="Duration in seconds (0=infinite)")
    args = parser.parse_args()

    run_producer(args.brokers, args.topic, args.rate, args.duration)
