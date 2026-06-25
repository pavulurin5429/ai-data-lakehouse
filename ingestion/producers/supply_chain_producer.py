"""
Supply Chain / IoT Telemetry Kafka Producer.
Generates sensor readings from warehouse, fleet, and manufacturing devices.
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

SENSOR_TYPES = {
    "temperature": {"unit": "celsius", "min": -25.0, "max": 80.0, "normal_range": (-5.0, 30.0)},
    "humidity": {"unit": "percent", "min": 0.0, "max": 100.0, "normal_range": (30.0, 70.0)},
    "pressure": {"unit": "psi", "min": 0.0, "max": 200.0, "normal_range": (14.0, 16.0)},
    "vibration": {"unit": "mm_s", "min": 0.0, "max": 50.0, "normal_range": (0.0, 5.0)},
    "gps_speed": {"unit": "km_h", "min": 0.0, "max": 120.0, "normal_range": (0.0, 90.0)},
    "fuel_level": {"unit": "percent", "min": 0.0, "max": 100.0, "normal_range": (20.0, 100.0)},
    "battery_voltage": {"unit": "volts", "min": 0.0, "max": 48.0, "normal_range": (11.5, 14.5)},
    "load_weight": {"unit": "kg", "min": 0.0, "max": 5000.0, "normal_range": (0.0, 3500.0)},
    "door_status": {"unit": "binary", "min": 0, "max": 1, "normal_range": (0, 1)},
    "co2_level": {"unit": "ppm", "min": 300.0, "max": 5000.0, "normal_range": (400.0, 1000.0)},
}

DEVICE_CATEGORIES = ["warehouse_sensor", "fleet_vehicle", "manufacturing_robot", "cold_chain", "conveyor_belt"]
WAREHOUSES = [f"WH{i:03d}" for i in range(1, 51)]
FLEET_VEHICLES = [f"VEH{i:04d}" for i in range(1, 201)]
DEVICE_IDS = (
    [f"WHS_{fake.uuid4()[:8].upper()}" for _ in range(300)] +
    [f"FLT_{fake.uuid4()[:8].upper()}" for _ in range(100)] +
    [f"MFG_{fake.uuid4()[:8].upper()}" for _ in range(100)]
)


def generate_reading(event_time: datetime = None) -> dict:
    if event_time is None:
        event_time = datetime.utcnow()

    sensor_type = random.choice(list(SENSOR_TYPES.keys()))
    spec = SENSOR_TYPES[sensor_type]
    device_id = random.choice(DEVICE_IDS)
    device_category = (
        "warehouse_sensor" if device_id.startswith("WHS")
        else "fleet_vehicle" if device_id.startswith("FLT")
        else "manufacturing_robot"
    )

    is_anomaly = random.random() < 0.03
    lo, hi = spec["normal_range"]
    if is_anomaly:
        reading = random.choice([
            round(random.uniform(spec["min"], lo * 0.8), 4),
            round(random.uniform(hi * 1.2, spec["max"]), 4),
        ])
    else:
        reading = round(random.uniform(lo, hi), 4)

    lat = round(random.uniform(25.0, 48.0), 6)
    lon = round(random.uniform(-122.0, -71.0), 6)

    return {
        "event_id": str(uuid.uuid4()),
        "device_id": device_id,
        "device_category": device_category,
        "sensor_type": sensor_type,
        "reading": reading,
        "unit": spec["unit"],
        "is_anomaly": is_anomaly,
        "warehouse_id": random.choice(WAREHOUSES) if device_category == "warehouse_sensor" else None,
        "vehicle_id": device_id if device_category == "fleet_vehicle" else None,
        "latitude": lat,
        "longitude": lon,
        "altitude_m": round(random.uniform(0, 500), 1),
        "battery_pct": round(random.uniform(10, 100), 1),
        "signal_strength_dbm": random.randint(-100, -40),
        "firmware_version": f"v{random.randint(1, 3)}.{random.randint(0, 9)}.{random.randint(0, 20)}",
        "sequence_number": random.randint(1, 9999999),
        "event_timestamp": event_time.isoformat(),
        "kafka_partition_key": device_id,
    }


def run_producer(bootstrap_servers: str, topic: str, rate_per_sec: int, duration_sec: int):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks=1,
        retries=2,
        linger_ms=20,
        batch_size=65536,
        compression_type="gzip",
    )

    interval = 1.0 / rate_per_sec
    start = time.time()
    sent = 0

    print(f"[Supply Chain Producer] Sending {rate_per_sec} events/sec to {topic}")

    try:
        while True:
            if duration_sec > 0 and (time.time() - start) > duration_sec:
                break

            reading = generate_reading()
            producer.send(topic, key=reading["kafka_partition_key"], value=reading)
            sent += 1

            if sent % 5000 == 0:
                elapsed = time.time() - start
                print(f"  Sent {sent} readings | {sent/elapsed:.1f} events/sec")

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n[Supply Chain Producer] Shutting down...")
    finally:
        producer.flush()
        producer.close()
        print(f"[Supply Chain Producer] Total sent: {sent}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--topic", default="supply.telemetry.raw")
    parser.add_argument("--rate", type=int, default=500)
    parser.add_argument("--duration", type=int, default=0)
    args = parser.parse_args()

    run_producer(args.brokers, args.topic, args.rate, args.duration)
