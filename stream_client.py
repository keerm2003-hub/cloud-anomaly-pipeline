from datetime import datetime, timezone
import random
import time
import uuid
import httpx

API_URL = "http://localhost:8000/ingest"

def generate_event(event_id: str):
    services = [
        "sap-invoice-bot",
        "erp-sync-worker",
        "kyc-ocr-service",
        "payment-gateway",
        "payroll-reconciler"
    ]
    regions = ["ap-south-1a", "ap-south-1b"]
    is_anomaly = random.random() < 0.05

    if not is_anomaly:
        return {
            "event_id": event_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service_name": random.choice(services),
            "region": random.choice(regions),
            "latency_ms": max(25.0, round(random.gauss(140, 35), 2)),
            "payload_kb": round(random.uniform(2.0, 45.0), 2),
            "retry_count": random.choices([0, 1, 2], weights=[0.93, 0.06, 0.01])[0],
            "cpu_util_pct": round(random.uniform(18.0, 58.0), 1),
            "status_code": 200
        }
    return {
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service_name": random.choice(services),
        "region": random.choice(regions),
        "latency_ms": round(random.uniform(1600, 4400), 2),
        "payload_kb": round(random.uniform(10.0, 110.0), 2),
        "retry_count": random.randint(4, 7),
        "cpu_util_pct": round(random.uniform(82.0, 99.0), 1),
        "status_code": random.choice([429, 500, 502, 503])
    }

def stream_events(total_events=500):
    random.seed(101)
    queued, duplicates, errors = 0, 0, 0
    sent_payloads = []

    print(f"Streaming {total_events} unique events + 25 duplicate retries to {API_URL}...")
    start = time.perf_counter()

    with httpx.Client(timeout=10.0) as client:
        for i in range(total_events):
            payload = generate_event(str(uuid.uuid4()))
            sent_payloads.append(payload)
            resp = client.post(API_URL, json=payload)
            if resp.status_code == 202:
                data = resp.json()
                if data["status"] == "queued":
                    queued += 1
                elif data["status"] == "duplicate_ignored":
                    duplicates += 1
            else:
                errors += 1

            # Every 20th event, replay an earlier event to test SETNX idempotency
            if (i + 1) % 20 == 0:
                dup_resp = client.post(API_URL, json=random.choice(sent_payloads))
                if dup_resp.status_code == 202 and dup_resp.json()["status"] == "duplicate_ignored":
                    duplicates += 1

    elapsed = round(time.perf_counter() - start, 2)
    print(f"\nDone in {elapsed}s -> Queued: {queued} | Duplicates Blocked: {duplicates} | Errors: {errors}")

if __name__ == "__main__":
    stream_events()
