import json
import os
import socket
import time
import httpx
import joblib
import pandas as pd
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
REMEDIATE_URL = os.getenv("REMEDIATE_URL", "http://docker.internal")
STREAM_NAME = "telemetry_stream"
DLQ_STREAM = "dlq:failed_alerts"
GROUP_NAME = "ml_workers"
CONSUMER_NAME = f"worker-{socket.gethostname()}-{os.getpid()}"
FEATURES = ["latency_ms", "payload_kb", "retry_count", "cpu_util_pct", "status_code"]

print(f"[{CONSUMER_NAME}] Loading model.pkl...")
model = joblib.load("model.pkl")

redis_client = redis.from_url(REDIS_URL, decode_responses=True)

try:
    redis_client.xgroup_create(name=STREAM_NAME, groupname=GROUP_NAME, id="0", mkstream=True)
    print(f"[{CONSUMER_NAME}] Created consumer group '{GROUP_NAME}'.")
except redis.exceptions.ResponseError as exc:
    if "BUSYGROUP" in str(exc):
        print(f"[{CONSUMER_NAME}] Joined existing consumer group '{GROUP_NAME}'.")
    else:
        raise

def dispatch_remediation_with_retry(event: dict, stream_id: str):
    """Calls /remediate with 3x exponential backoff (1s, 2s, 4s); routes to DLQ if all fail."""
    max_attempts = 3
    last_error = ""

    with httpx.Client(timeout=5.0) as client:
        for attempt in range(max_attempts):
            try:
                resp = client.post(REMEDIATE_URL, json=event)
                if resp.status_code == 200:
                    print(f"   -> [REMEDIATED] event_id={event['event_id']} on attempt {attempt + 1}")
                    return
                last_error = f"HTTP {resp.status_code}"
            except Exception as exc:
                last_error = str(exc)

            backoff_sec = 2 ** attempt  # 1s, 2s, 4s
            print(f"   -> [RETRY {attempt + 1}/{max_attempts}] Webhook failed ({last_error}), backing off {backoff_sec}s...")
            time.sleep(backoff_sec)

    # All 3 attempts failed -> route to Dead-Letter Stream so zero alerts are lost
    redis_client.xadd(
        DLQ_STREAM,
        {
            "original_stream_id": stream_id,
            "event_id": event["event_id"],
            "service_name": event["service_name"],
            "error": last_error,
            "payload": json.dumps(event)
        }
    )
    redis_client.incr("metrics:dlq_count")
    print(f"   -> [DLQ ROUTED] event_id={event['event_id']} moved to {DLQ_STREAM} after {max_attempts} failures")

def process_message(stream_id: str, raw_payload: str):
    start_time = time.perf_counter()
    event = json.loads(raw_payload)

    df = pd.DataFrame([{feat: event[feat] for feat in FEATURES}])
    prediction = model.predict(df)[0]
    inference_ms = round((time.perf_counter() - start_time) * 1000, 3)

    redis_client.incr("metrics:total_processed")
    redis_client.lpush("metrics:inference_latencies", inference_ms)
    redis_client.ltrim("metrics:inference_latencies", 0, 999)

    if prediction == -1:
        redis_client.incr("metrics:total_anomalies")
        print(
            f"[ANOMALY ALERT] id={event['event_id']} | service={event['service_name']} | "
            f"latency={event['latency_ms']}ms | status={event['status_code']}"
        )
        dispatch_remediation_with_retry(event, stream_id)
    else:
        print(
            f"[NORMAL] id={event['event_id']} | service={event['service_name']} | "
            f"latency={event['latency_ms']}ms | infer={inference_ms}ms"
        )

    redis_client.xack(STREAM_NAME, GROUP_NAME, stream_id)

def reclaim_orphaned_messages():
    """Crash recovery: reclaims messages pending >15s from dead/crashed workers via XAUTOCLAIM."""
    try:
        result = redis_client.xautoclaim(
            name=STREAM_NAME,
            groupname=GROUP_NAME,
            consumername=CONSUMER_NAME,
            min_idle_time=15000,
            start_id="0-0",
            count=10
        )
        claimed_entries = result[1] if len(result) > 1 else []
        for stream_id, fields in claimed_entries:
            if fields:
                print(f"[{CONSUMER_NAME}] [XAUTOCLAIM RECOVERY] Reclaimed orphaned message {stream_id}")
                process_message(stream_id, fields["payload"])
    except Exception as exc:
        print(f"[{CONSUMER_NAME}] XAUTOCLAIM check error: {exc}")

def run_worker():
    print(f"[{CONSUMER_NAME}] Running startup XAUTOCLAIM check & listening for telemetry...")
    reclaim_orphaned_messages()
    last_claim_check = time.time()

    while True:
        try:
            # Periodically check for orphaned messages every 15 seconds
            if time.time() - last_claim_check > 15:
                reclaim_orphaned_messages()
                last_claim_check = time.time()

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
