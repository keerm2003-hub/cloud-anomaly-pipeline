import json
from datetime import datetime, timezone
import joblib
import matplotlib.pyplot as plt
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import classification_report, f1_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

# 1. Load the 5,000 synthetic telemetry events generated on Day 1
df = pd.read_csv("gateway_telemetry.csv")
features = ["latency_ms", "payload_kb", "retry_count", "cpu_util_pct", "status_code"]
X = df[features]
y_true = df["is_anomaly"]

best_pipeline = None
best_f1 = 0.0
best_c = 0.05

# 2. Tune contamination hyperparameter and select the best pipeline
print("--- Comparing Contamination Rates ---")
for c in [0.03, 0.05, 0.08]:
    pipe = Pipeline([
        ("scaler", StandardScaler()),
        ("model", IsolationForest(n_estimators=150, contamination=c, random_state=42))
    ])
    pipe.fit(X)
    preds = [1 if p == -1 else 0 for p in pipe.predict(X)]
    score = f1_score(y_true, preds)
    print(f"Contamination={c} -> F1-Score: {score:.4f}")
    if score > best_f1:
        best_f1 = score
        best_pipeline = pipe
        best_c = c

final_preds = [1 if p == -1 else 0 for p in best_pipeline.predict(X)]
print(f"\n--- Best Pipeline Report (contamination={best_c}) ---")
print(classification_report(y_true, final_preds, target_names=["Normal (0)", "Anomaly (1)"]))

# 3. Export serialized model artifact for real-time inference workers
joblib.dump(best_pipeline, "model.pkl")

# 4. Export MLOps model registry metadata (used by /model-info & CI quality gate)
metadata = {
    "model_version": "v1.0.0",
    "algorithm": "StandardScaler + IsolationForest",
    "contamination": best_c,
    "n_estimators": 150,
    "features": features,
    "training_samples": len(df),
    "f1_score": round(best_f1, 4),
    "trained_at_utc": datetime.now(timezone.utc).isoformat()
}
with open("model_metadata.json", "w") as f:
    json.dump(metadata, f, indent=2)

# 5. Generate scatter plot for README.md and M.Tech report
plt.figure(figsize=(9, 5))
normal = df[df["is_anomaly"] == 0]
anom = df[df["is_anomaly"] == 1]
plt.scatter(normal["latency_ms"], normal["cpu_util_pct"], alpha=0.4, label="Normal", s=15)
plt.scatter(anom["latency_ms"], anom["cpu_util_pct"], color="red", label="Anomaly", s=25)
plt.xlabel("API Gateway Latency (ms)")
plt.ylabel("Pod CPU Utilization (%)")
plt.title("Cloud Gateway Telemetry: Healthy vs. Anomalous Traffic")
plt.legend()
plt.tight_layout()
plt.savefig("anomaly_distribution.png", dpi=150)

print("\nSuccessfully generated: model.pkl, model_metadata.json, and anomaly_distribution.png")
