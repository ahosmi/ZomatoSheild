import os
import joblib
import numpy as np
from typing import Optional
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from azure.cosmos import CosmosClient
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(
    title="ZomatoShield AI",
    description="Real-Time Surge Intelligence & Zero-Trust Security Platform",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Load ML Models ───────────────────────────────────────────────────────────
MODEL_DIR = "./models"
try:
    iso_forest  = joblib.load(f"{MODEL_DIR}/isolation_forest.pkl")
    scaler_api  = joblib.load(f"{MODEL_DIR}/scaler_api.pkl")
    xgb_model   = joblib.load(f"{MODEL_DIR}/xgb_delay.pkl")
    print("[API] ML models loaded successfully")
except FileNotFoundError:
    print("[API] WARNING: Models not found. Run train_models.py first.")
    iso_forest = xgb_model = scaler_api = None

# ─── Cosmos DB Client ─────────────────────────────────────────────────────────
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT")
COSMOS_KEY      = os.getenv("COSMOS_KEY")
COSMOS_DB       = os.getenv("COSMOS_DB", "zomatoshield")

cosmos_client = CosmosClient(COSMOS_ENDPOINT, credential=COSMOS_KEY)
db            = cosmos_client.get_database_client(COSMOS_DB)
surge_c       = db.get_container_client("surge_metrics")
threat_c      = db.get_container_client("threat_alerts")
rider_c       = db.get_container_client("rider_metrics")

# ─── Request / Response Models ────────────────────────────────────────────────
class DelayPredictionRequest(BaseModel):
    zone: str
    surge_score: float
    active_riders: int
    avg_speed_kmh: float
    hour_of_day: int
    is_raining: int        # 0 or 1
    is_weekend: int        # 0 or 1
    order_count: int

class AnomalyCheckRequest(BaseModel):
    ip: str
    request_count: int
    error_rate: float      # 0.0 to 1.0
    response_time_ms: float
    hit_count: int

# ─── Endpoints ────────────────────────────────────────────────────────────────
@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "ZomatoShield AI",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "models_loaded": iso_forest is not None,
    }

@app.get("/metrics/surge")
def get_all_surge_metrics():
    """Returns surge score for all zones. Power BI / dashboard polls this."""
    try:
        items = list(surge_c.read_all_items())
        return {"zones": items, "count": len(items)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/metrics/surge/{zone}")
def get_zone_surge(zone: str):
    try:
        item = surge_c.read_item(item=f"surge_{zone}", partition_key=zone)
        return item
    except Exception:
        raise HTTPException(status_code=404, detail=f"Zone '{zone}' not found")

@app.get("/metrics/riders")
def get_rider_metrics():
    try:
        items = list(rider_c.read_all_items())
        return {"zones": items, "count": len(items)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/alerts/threats")
def get_threat_alerts(min_level: Optional[str] = "SUSPICIOUS"):
    """
    Returns active threat IPs. Kong rate-limits this endpoint.
    min_level: SUSPICIOUS | THREAT | CRITICAL
    """
    level_order = {"SUSPICIOUS": 1, "THREAT": 2, "CRITICAL": 3}
    min_score   = level_order.get(min_level, 1)
    try:
        all_threats = list(threat_c.read_all_items())
        filtered    = [
            t for t in all_threats
            if level_order.get(t.get("threat_level", "CLEAN"), 0) >= min_score
        ]
        filtered.sort(key=lambda x: x.get("threat_score", 0), reverse=True)
        return {"threats": filtered, "count": len(filtered)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/predict/delay")
def predict_delay(req: DelayPredictionRequest):
    """XGBoost delay risk prediction for a zone."""
    if xgb_model is None:
        raise HTTPException(status_code=503, detail="Model not loaded. Run train_models.py")

    features = np.array([[
        req.surge_score, req.active_riders, req.avg_speed_kmh,
        req.hour_of_day, req.is_raining, req.is_weekend, req.order_count
    ]])
    prob     = xgb_model.predict_proba(features)[0][1]
    risk     = "HIGH" if prob > 0.6 else "MEDIUM" if prob > 0.35 else "LOW"

    return {
        "zone": req.zone,
        "delay_risk": risk,
        "probability": round(float(prob), 4),
        "recommendation": {
            "HIGH":   "Dispatch surge riders immediately. Notify customers of delay.",
            "MEDIUM": "Monitor zone. Pre-position 2-3 extra riders.",
            "LOW":    "No action needed.",
        }[risk],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

@app.post("/predict/anomaly")
def predict_anomaly(req: AnomalyCheckRequest):
    """Isolation Forest anomaly check for an IP's request pattern."""
    if iso_forest is None:
        raise HTTPException(status_code=503, detail="Model not loaded. Run train_models.py")

    features = scaler_api.transform([[
        req.request_count, req.error_rate,
        req.response_time_ms, req.hit_count
    ]])
    score        = iso_forest.decision_function(features)[0]  # negative = more anomalous
    is_anomaly   = iso_forest.predict(features)[0] == -1

    return {
        "ip": req.ip,
        "is_anomaly": bool(is_anomaly),
        "anomaly_score": round(float(score), 4),  # more negative = more suspicious
        "action": "BLOCK" if is_anomaly else "ALLOW",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

@app.get("/dashboard/summary")
def dashboard_summary():
    """Single endpoint Power BI / Streamlit can call for all headline metrics."""
    try:
        surge_items  = list(surge_c.read_all_items())
        threat_items = list(threat_c.read_all_items())
        rider_items  = list(rider_c.read_all_items())

        critical_zones  = [z for z in surge_items if z.get("surge_level") == "CRITICAL"]
        active_threats  = [t for t in threat_items if t.get("threat_level") in ("THREAT", "CRITICAL")]
        total_riders    = sum(r.get("active_riders", 0) for r in rider_items)
        avg_surge       = round(
            sum(z.get("surge_score", 0) for z in surge_items) / max(len(surge_items), 1), 2
        )

        return {
            "kpi": {
                "critical_surge_zones": len(critical_zones),
                "active_threats":       len(active_threats),
                "avg_surge_score":      avg_surge,
                "total_active_riders":  total_riders,
            },
            "surge_zones":   surge_items,
            "top_threats":   sorted(active_threats, key=lambda x: x.get("threat_score", 0), reverse=True)[:10],
            "rider_zones":   rider_items,
            "generated_at":  datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
