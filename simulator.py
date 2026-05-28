import json
import time
import random
import asyncio
import argparse
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer
from dotenv import load_dotenv
import os

load_dotenv()
fake = Faker("en_IN")

# ─── Kafka Producer ──────────────────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BROKER", "localhost:9092"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3,
)

# ─── Constants ───────────────────────────────────────────────────────────────
ZONES = [
    "Kolkata_ParkStreet",  "Kolkata_Saltlake",  "Kolkata_Newmarket",
    "Kolkata_Howrah",      "Kolkata_Jadavpur",  "Kolkata_Tollygunge",
    "Kolkata_Behala",      "Kolkata_Dumdum",    "Kolkata_Barasat",
    "Kolkata_Ultadanga",
]
RESTAURANTS = [f"rest_{i:03d}" for i in range(1, 81)]
USERS       = [f"user_{i:05d}" for i in range(1, 5001)]
RIDERS      = [f"rider_{i:03d}" for i in range(1, 121)]
ENDPOINTS   = ["/orders", "/menu", "/restaurants", "/track", "/search",
               "/auth/login", "/payments", "/ratings", "/offers"]
LAT_MIN, LAT_MAX = 22.45, 22.70
LON_MIN, LON_MAX = 88.25, 88.50
MALICIOUS_IPS = [f"45.{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}"
                 for _ in range(30)]
NORMAL_IPS = [fake.ipv4_public() for _ in range(200)]

# ─── Surge Mode Config ───────────────────────────────────────────────────────
SURGE_MODES = {
    "normal":        {"order_rate": 1.0, "api_multiplier": 1.0,  "rider_speed": (22, 45), "delay_factor": 1.0,  "description": "Normal evening traffic"},
    "cricket_surge": {"order_rate": 4.8, "api_multiplier": 3.2,  "rider_speed": (12, 28), "delay_factor": 2.1,  "description": "IPL match — massive order spike"},
    "rain_surge":    {"order_rate": 3.1, "api_multiplier": 2.0,  "rider_speed": (8,  20), "delay_factor": 2.8,  "description": "Heavy monsoon — slow riders"},
    "friday_night":  {"order_rate": 2.6, "api_multiplier": 1.8,  "rider_speed": (18, 38), "delay_factor": 1.6,  "description": "Friday 9 PM — weekend spike"},
    "ddos_attack":   {"order_rate": 1.0, "api_multiplier": 18.0, "rider_speed": (22, 45), "delay_factor": 1.0,  "description": "DDoS simulation — API flood"},
}

def now_iso():
    return datetime.now(timezone.utc).isoformat()

# ─── Event Generators ────────────────────────────────────────────────────────
def generate_order_event(surge_mode):
    mode = SURGE_MODES[surge_mode]
    return {
        "event_type": "order_placed",
        "order_id": fake.uuid4(),
        "user_id": random.choice(USERS),
        "restaurant_id": random.choice(RESTAURANTS),
        "zone": random.choice(ZONES),
        "order_value": round(random.uniform(150, 1200), 2),
        "items_count": random.randint(1, 6),
        "estimated_eta_min": int(random.randint(25, 45) * mode["delay_factor"]),
        "surge_mode": surge_mode,
        "timestamp": now_iso(),
    }

def generate_gps_event(surge_mode):
    mode = SURGE_MODES[surge_mode]
    speed_min, speed_max = mode["rider_speed"]
    return {
        "event_type": "rider_gps",
        "rider_id": random.choice(RIDERS),
        "lat": round(random.uniform(LAT_MIN, LAT_MAX), 6),
        "lon": round(random.uniform(LON_MIN, LON_MAX), 6),
        "speed_kmh": round(random.uniform(speed_min, speed_max), 1),
        "bearing_deg": random.randint(0, 359),
        "zone": random.choice(ZONES),
        "surge_mode": surge_mode,
        "timestamp": now_iso(),
    }

def generate_api_log_event(surge_mode):
    mode = SURGE_MODES[surge_mode]
    is_malicious = (
        (surge_mode == "ddos_attack" and random.random() < 0.75) or
        (surge_mode != "ddos_attack" and random.random() < 0.04)
    )
    if is_malicious:
        ip           = random.choice(MALICIOUS_IPS)
        endpoint     = random.choice(["/orders", "/auth/login", "/payments"])
        req_count    = random.randint(150, 900)
        status_code  = random.choice([429, 401, 403])
        user_agent   = random.choice(["python-requests/2.28", "curl/7.68.0", "Scrapy/2.9"])
    else:
        ip           = random.choice(NORMAL_IPS)
        endpoint     = random.choice(ENDPOINTS)
        req_count    = random.randint(1, 12)
        status_code  = random.choice([200, 200, 200, 201, 404, 500])
        user_agent   = random.choice(["ZomatoApp/18.2 (Android)", "ZomatoApp/18.2 (iOS)"])

    return {
        "event_type": "api_log",
        "ip": ip,
        "endpoint": endpoint,
        "method": "POST" if endpoint in ["/orders", "/auth/login"] else "GET",
        "request_count": req_count,
        "status_code": status_code,
        "response_time_ms": random.randint(8, 2400),
        "user_agent": user_agent,
        "is_malicious": is_malicious,
        "surge_mode": surge_mode,
        "timestamp": now_iso(),
    }

# ─── Async Publishers ─────────────────────────────────────────────────────────
def publish(topic, event):
    producer.send(topic, value=event)
    print(f"[{event['event_type'].upper():<15}] {topic} | {str(event)[:100]}...")

async def run_order_simulator(surge_mode):
    rate = SURGE_MODES[surge_mode]["order_rate"]
    while True:
        publish("zomato.orders", generate_order_event(surge_mode))
        await asyncio.sleep(1.5 / rate)

async def run_gps_simulator(surge_mode):
    while True:
        for _ in range(random.randint(3, 8)):
            publish("zomato.gps", generate_gps_event(surge_mode))
        await asyncio.sleep(0.5)

async def run_api_log_simulator(surge_mode):
    api_mult = SURGE_MODES[surge_mode]["api_multiplier"]
    while True:
        publish("zomato.api_logs", generate_api_log_event(surge_mode))
        await asyncio.sleep(0.3 / api_mult)

async def main(surge_mode):
    m = SURGE_MODES[surge_mode]
    print("=" * 60)
    print(f"  ZomatoShield Simulator")
    print(f"  Mode   : {surge_mode.upper()}")
    print(f"  Status : {m['description']}")
    print(f"  Orders : {m['order_rate']}x  |  API: {m['api_multiplier']}x")
    print("=" * 60)
    await asyncio.gather(
        run_order_simulator(surge_mode),
        run_gps_simulator(surge_mode),
        run_api_log_simulator(surge_mode),
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=list(SURGE_MODES.keys()), default="normal")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.mode))
    except KeyboardInterrupt:
        print("\nStopped.")
        producer.close()
