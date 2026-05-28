import os
import glob
import time
from datetime import datetime, timezone
from azure.storage.blob import BlobServiceClient, ContainerClient
from dotenv import load_dotenv

load_dotenv()

ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
ADLS_CONTAINER         = os.getenv("ADLS_CONTAINER", "zomatoshield")
OUTPUT_PATH            = os.getenv("OUTPUT_PATH", "/tmp/zomatoshield")
UPLOAD_INTERVAL_SEC    = 60  

# ─── Client Setup ────────────────────────────────────────────────────────────
blob_service = BlobServiceClient.from_connection_string(ADLS_CONNECTION_STRING)

def get_or_create_container():
    try:
        blob_service.create_container(ADLS_CONTAINER)
        print(f"[ADLS] Created container: {ADLS_CONTAINER}")
    except Exception:
        pass  # already exists
    return blob_service.get_container_client(ADLS_CONTAINER)

container_client = get_or_create_container()

# ─── Upload Helper ────────────────────────────────────────────────────────────
already_uploaded = set()  

def adls_path(local_subdir: str, filename: str) -> str:
    """
    Generates a partitioned ADLS path like:
      processed/surge_scores/year=2025/month=05/day=23/file.parquet
    """
    now = datetime.now(timezone.utc)
    return (
        f"processed/{local_subdir}/"
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"{filename}"
    )

def upload_new_parquets(local_subdir: str):
    pattern = f"{OUTPUT_PATH}/{local_subdir}/*.parquet"
    files = glob.glob(pattern)
    new_files = [f for f in files if f not in already_uploaded]

    for filepath in new_files:
        filename = os.path.basename(filepath)
        blob_path = adls_path(local_subdir, filename)

        with open(filepath, "rb") as f:
            container_client.upload_blob(
                name=blob_path,
                data=f,
                overwrite=True
            )

        already_uploaded.add(filepath)
        print(f"[ADLS] Uploaded → {blob_path}")

def upload_raw_events(local_subdir: str, category: str):
    """Uploads raw event parquets under raw/ prefix."""
    pattern = f"{OUTPUT_PATH}/{local_subdir}/*.parquet"
    files = glob.glob(pattern)
    new_files = [f for f in files if f not in already_uploaded]

    for filepath in new_files:
        filename = os.path.basename(filepath)
        now = datetime.now(timezone.utc)
        blob_path = (
            f"raw/{category}/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
            f"{filename}"
        )
        with open(filepath, "rb") as f:
            container_client.upload_blob(name=blob_path, data=f, overwrite=True)

        already_uploaded.add(filepath)
        print(f"[ADLS] Uploaded → {blob_path}")


if __name__ == "__main__":
    print(f"ZomatoShield ADLS Writer — uploading every {UPLOAD_INTERVAL_SEC}s")
    print(f"Container: {ADLS_CONTAINER}")
    while True:
        try:
            # Processed (analytics outputs)
            upload_new_parquets("surge_scores")
            upload_new_parquets("api_threats")
            upload_new_parquets("rider_metrics")
        except Exception as e:
            print(f"[ERROR] ADLS upload failed: {e}")
        time.sleep(UPLOAD_INTERVAL_SEC)
