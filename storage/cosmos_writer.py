import os
import json
import glob
import time
import pandas as pd
from datetime import datetime, timezone
from azure.cosmos import CosmosClient, PartitionKey, exceptions
from dotenv import load_dotenv

load_dotenv()

COSMOS_ENDPOINT  = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY       = os.getenv("COSMOS_KEY")
COSMOS_DB        = os.getenv("COSMOS_DB", "zomatoshield")
OUTPUT_PATH      = os.getenv("OUTPUT_PATH", "/tmp/zomatoshield")

# ─── Cosmos DB Setup ──────────────────────────────────────────────────────────
client = CosmosClient(COSMOS_ENDPOINT, credential=COSMOS_KEY)

def get_or_create_container(db, name, partition_key):
    try:
        return db.create_container(
            id=name,
            partition_key=PartitionKey(path=partition_key),
            offer_throughput=400  
        )
    except exceptions.CosmosResourceExistsError:
        return db.get_container_client(name)

db = client.create_database_if_not_exists(id=COSMOS_DB)

surge_container  = get_or_create_container(db, "surge_metrics",  "/zone")
threat_container = get_or_create_container(db, "threat_alerts",  "/ip")
rider_container  = get_or_create_container(db, "rider_metrics",  "/zone")

def now_iso():
    return datetime.now(timezone.utc).isoformat()

# ─── Upsert Helpers ───────────────────────────────────────────────────────────
def upsert_surge_metrics(parquet_dir):
    """Reads latest surge parquet batch and upserts into Cosmos."""
    files = sorted(glob.glob(f"{parquet_dir}/*.parquet"))
    if not files:
        return
    df = pd.read_parquet(files[-1])  # latest batch
    for _, row in df.iterrows():
        doc = {
            "id": f"surge_{row['zone']}",   # one live doc per zone (overwrites)
            "zone": row["zone"],
            "order_count": int(row["order_count"]),
            "avg_eta_min": round(float(row["avg_eta_min"]), 1),
            "surge_score": round(float(row["surge_score"]), 2),
            "surge_level": row["surge_level"],
            "window_start": str(row["window"]["start"]),
            "window_end":   str(row["window"]["end"]),
            "updated_at":   now_iso(),
        }
        surge_container.upsert_item(doc)
        print(f"[COSMOS] surge upserted → zone={doc['zone']} level={doc['surge_level']} score={doc['surge_score']}")

def upsert_threat_alerts(parquet_dir):
    """Upserts threat records — only writes SUSPICIOUS and above."""
    files = sorted(glob.glob(f"{parquet_dir}/*.parquet"))
    if not files:
        return
    df = pd.read_parquet(files[-1])
    threats = df[df["threat_level"].isin(["SUSPICIOUS", "THREAT", "CRITICAL"])]
    for _, row in threats.iterrows():
        doc = {
            "id": f"threat_{row['ip'].replace('.', '_')}_{row['endpoint'].replace('/', '_')}",
            "ip": row["ip"],
            "endpoint": row["endpoint"],
            "hit_count": int(row["hit_count"]),
            "total_requests": int(row["total_requests"]),
            "error_count": int(row["error_count"]),
            "threat_score": round(float(row["threat_score"]), 2),
            "threat_level": row["threat_level"],
            "window_start": str(row["window"]["start"]),
            "updated_at":   now_iso(),
        }
        threat_container.upsert_item(doc)
        print(f"[COSMOS] threat upserted → ip={doc['ip']} level={doc['threat_level']} score={doc['threat_score']}")

def upsert_rider_metrics(parquet_dir):
    """Upserts rider availability per zone."""
    files = sorted(glob.glob(f"{parquet_dir}/*.parquet"))
    if not files:
        return
    df = pd.read_parquet(files[-1])
    for _, row in df.iterrows():
        doc = {
            "id": f"riders_{row['zone']}",
            "zone": row["zone"],
            "active_riders": int(row["active_riders"]),
            "avg_speed_kmh": round(float(row["avg_speed_kmh"]), 1),
            "rider_status": row["rider_status"],
            "updated_at": now_iso(),
        }
        rider_container.upsert_item(doc)
        print(f"[COSMOS] riders upserted → zone={doc['zone']} riders={doc['active_riders']} status={doc['rider_status']}")


if __name__ == "__main__":
    print("ZomatoShield Cosmos DB Writer — polling every 30s")
    while True:
        try:
            upsert_surge_metrics(f"{OUTPUT_PATH}/surge_scores")
            upsert_threat_alerts(f"{OUTPUT_PATH}/api_threats")
            upsert_rider_metrics(f"{OUTPUT_PATH}/rider_metrics")
        except Exception as e:
            print(f"[ERROR] {e}")
        time.sleep(30)
