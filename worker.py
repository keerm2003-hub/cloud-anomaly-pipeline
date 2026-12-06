import json
import os
import socket
import time
import joblib
import pandas as pd
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_NAME = "telemetry_stream"
GROUP_NAME = "ml_workers"
CONSUMER_NAME = f"worker-{socket.gethostname()}-{os.getpid()}"
FEATURES = ["latency_ms", "payload_kb", "retry_count", "cpu_util_pct", "status_code"]

# 1. Load the trained StandardScaler + IsolationForest pipeline once at startup
print(f"[{CONSUMER_NAME}] Loading model.pkl...")
model = joblib.load("model.pkl")

redis_client = redis.from_url(REDIS_URL, decode_responses=True)

# 2. Initialize Redis Stream Consumer Group (safe if already created)
try:
    redis_client.xgroup_create(name=STREAM_NAME, groupname=GROUP_NAME, id="0", mkstream=True)
    print(f"[{CONSUMER_NAME}] Created consumer group '{GROUP_NAME}' on '{STREAM_NAME}'.")
except redis.exceptions.ResponseError as exc:
    if "BUSYGROUP" in str(exc):
        print(f"[{CONSUMER_NAME}] Joined existing consumer group '{GROUP_NAME}'.")
    else:
        raise

def process_message(stream_id: str, raw_payload: str):
    start_time = time.perf_counter()
    event = json.loads(raw_payload)

    # Build 1-row DataFrame in exact training feature order
    df = pd.DataFrame([{feat: event[feat] for feat in FEATURES}])
    prediction = model.predict(df)[0]  # -1 = anomaly, 1 = normal
    inference_ms = round((time.perf_counter() - start_time) * 1000, 3)

    redis_client.incr("metrics:total_processed")
    redis_client.lpush("metrics:inference_latencies", inference_ms)
    redis_client.ltrim("metrics:inference_latencies", 0, 999)

    if prediction == -1:
        redis_client.incr("metrics:total_anomalies")
        print(
            f"[ANOMALY ALERT] id={event['event_id']} | service={event['service_name']} | "
            f"latency={event['latency_ms']}ms | status={event['status_code']} | infer={inference_ms}ms"
        )
    else:
        print(
            f"[NORMAL] id={event['event_id']} | service={event['service_name']} | "
            f"latency={event['latency_ms']}ms | infer={inference_ms}ms"
        )

    # 3. Acknowledge message so Redis clears it from Pending Entries List (PEL)
    redis_client.xack(STREAM_NAME, GROUP_NAME, stream_id)

def run_worker():
    print(f"[{CONSUMER_NAME}] Listening for telemetry events...")
    while True:
        try:
            messages = redis_client.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=10,
                block=2000
            )
            if not messages:
                continue

            for _, entries in messages:
                for stream_id, fields in entries:
                    process_message(stream_id, fields["payload"])

        except KeyboardInterrupt:
            print(f"\n[{CONSUMER_NAME}] Shutting down gracefully.")
            break
        except Exception as exc:
            print(f"[{CONSUMER_NAME}] Stream read error: {exc}")
            time.sleep(1)

if __name__ == "__main__":
    run_worker()
