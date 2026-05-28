import os
import joblib
import numpy as np
import pandas as pd
from datetime import datetime
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.preprocessing import StandardScaler
import xgboost as xgb

MODEL_DIR = "./models"
os.makedirs(MODEL_DIR, exist_ok=True)

print("=" * 55)
print("  ZomatoShield ML Training")
print("=" * 55)

# ─── Generate Synthetic Training Data ────────────────────────────────────────
np.random.seed(42)
N = 10_000

# ── API Log Features ───────────────────────────────────
print("\n[1/4] Generating API log training data...")

# Normal traffic pattern
normal_traffic = pd.DataFrame({
    "request_count":    np.random.randint(1, 15, size=int(N * 0.94)),
    "error_rate":       np.random.beta(1, 10, size=int(N * 0.94)),     # low error rate
    "response_time_ms": np.random.normal(180, 60, size=int(N * 0.94)).clip(20, 600),
    "hit_count":        np.random.randint(1, 8, size=int(N * 0.94)),
    "is_malicious":     np.zeros(int(N * 0.94)),
})

# Malicious / bot traffic
malicious_traffic = pd.DataFrame({
    "request_count":    np.random.randint(200, 900, size=int(N * 0.06)),
    "error_rate":       np.random.beta(5, 2, size=int(N * 0.06)),       
    "response_time_ms": np.random.normal(50, 20, size=int(N * 0.06)).clip(10, 200),
    "hit_count":        np.random.randint(50, 500, size=int(N * 0.06)),
    "is_malicious":     np.ones(int(N * 0.06)),
})

api_df = pd.concat([normal_traffic, malicious_traffic], ignore_index=True).sample(frac=1)
api_features = ["request_count", "error_rate", "response_time_ms", "hit_count"]

# ── Train Isolation Forest ─────────────────────────────────────────────────────
print("[2/4] Training Isolation Forest (API anomaly detection)...")

scaler_api = StandardScaler()
X_api = scaler_api.fit_transform(api_df[api_features])

iso_forest = IsolationForest(
    n_estimators=200,
    contamination=0.06,   
    random_state=42,
    n_jobs=-1,
)
iso_forest.fit(X_api)

# Evaluate (Isolation Forest is unsupervised, but we have ground truth labels)
preds = iso_forest.predict(X_api)
preds_binary = (preds == -1).astype(int)  # -1 = anomaly → 1
true_labels = api_df["is_malicious"].astype(int)
print(classification_report(true_labels, preds_binary,
                             target_names=["Normal", "Anomaly"]))

joblib.dump(iso_forest, f"{MODEL_DIR}/isolation_forest.pkl")
joblib.dump(scaler_api, f"{MODEL_DIR}/scaler_api.pkl")
print(f"  Saved → {MODEL_DIR}/isolation_forest.pkl")

# ── Generate Delivery Delay Training Data ─────────────────────────────────────
print("\n[3/4] Generating delivery delay training data...")

surge_scores   = np.random.uniform(0, 10, N)
active_riders  = np.random.randint(1, 50, N)
avg_speed      = np.random.uniform(5, 45, N)
hour_of_day    = np.random.randint(0, 24, N)
is_raining     = np.random.choice([0, 1], N, p=[0.75, 0.25])
is_weekend     = np.random.choice([0, 1], N, p=[0.71, 0.29])
order_count    = np.random.randint(1, 100, N)


delay_score = (
    surge_scores * 0.35
    + (1 / (active_riders + 1)) * 120
    + (1 / (avg_speed + 1)) * 80
    + is_raining * 2.5
    + is_weekend * 1.2
    + (hour_of_day.clip(19, 23) - 19) * 0.8  # evening spike
)
high_delay = (delay_score > delay_score.mean() + 0.5 * delay_score.std()).astype(int)

delay_df = pd.DataFrame({
    "surge_score":   surge_scores,
    "active_riders": active_riders,
    "avg_speed_kmh": avg_speed,
    "hour_of_day":   hour_of_day,
    "is_raining":    is_raining,
    "is_weekend":    is_weekend,
    "order_count":   order_count,
    "high_delay":    high_delay,
})

print(f"  Class balance: {high_delay.mean()*100:.1f}% high delay cases")

# ── Train XGBoost ─────────────────────────────────────────────────────────────
print("[4/4] Training XGBoost (delay prediction)...")

delay_features = ["surge_score", "active_riders", "avg_speed_kmh",
                  "hour_of_day", "is_raining", "is_weekend", "order_count"]

X = delay_df[delay_features]
y = delay_df["high_delay"]

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

xgb_model = xgb.XGBClassifier(
    n_estimators=200,
    max_depth=5,
    learning_rate=0.08,
    subsample=0.8,
    colsample_bytree=0.8,
    use_label_encoder=False,
    eval_metric="logloss",
    random_state=42,
    n_jobs=-1,
)
xgb_model.fit(X_train, y_train, eval_set=[(X_test, y_test)], verbose=False)

y_pred = xgb_model.predict(X_test)
y_prob = xgb_model.predict_proba(X_test)[:, 1]

print(classification_report(y_test, y_pred, target_names=["Normal", "High Delay"]))
print(f"  ROC-AUC: {roc_auc_score(y_test, y_prob):.4f}")

# Feature importance
importance = pd.Series(
    xgb_model.feature_importances_,
    index=delay_features
).sort_values(ascending=False)
print("\n  Feature Importance:")
for feat, imp in importance.items():
    bar = "█" * int(imp * 40)
    print(f"  {feat:<20} {bar} {imp:.3f}")

joblib.dump(xgb_model, f"{MODEL_DIR}/xgb_delay.pkl")
print(f"\n  Saved → {MODEL_DIR}/xgb_delay.pkl")

print("\n" + "=" * 55)
print("  Training complete. Models saved to ./models/")
print("  Load them in FastAPI with joblib.load()")
print("=" * 55)
