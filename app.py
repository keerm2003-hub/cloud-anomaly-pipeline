import json
import os
import random
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_NAME = "telemetry_stream"
DLQ_STREAM = "dlq:failed_alerts"

app = FastAPI(
    title="Cloud-Native Distributed Event Ingestion & Real-Time Anomaly Detection Pipeline",
    version="1.1.0"
)

redis_client = redis.from_url(REDIS_URL, decode_responses=True)

class TelemetryEvent(BaseModel):
    event_id: str = Field(..., description="Unique UUID for idempotent deduplication")
    timestamp: str
    service_name: str
    region: str
    latency_ms: float = Field(..., ge=0)
    payload_kb: float = Field(..., ge=0)
    retry_count: int = Field(..., ge=0)
    cpu_util_pct: float = Field(..., ge=0, le=100)
    status_code: int = Field(..., ge=100, le=599)

@app.get("/health")
def health_check():
    try:
        redis_client.ping()
        return {"status": "healthy", "redis": "connected"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}")

@app.get("/model-info")
def get_model_info():
    if not os.path.exists("model_metadata.json"):
        raise HTTPException(status_code=404, detail="model_metadata.json not found")
    with open("model_metadata.json", "r") as f:
        return json.load(f)

@app.post("/ingest", status_code=status.HTTP_202_ACCEPTED)
def ingest_telemetry(event: TelemetryEvent):
    # 1. Redis SETNX idempotency guard (24-hour TTL)
    idempotency_key = f"idemp:{event.event_id}"
    is_new = redis_client.set(idempotency_key, "1", nx=True, ex=86400)

    if not is_new:
        redis_client.incr("metrics:duplicate_blocked")
        return {
            "status": "duplicate_ignored",
            "event_id": event.event_id,
            "message": "Event already ingested; idempotency preserved."
        }

    # 2. Publish to Redis Stream with approximate MAXLEN cap to prevent OOM
    stream_id = redis_client.xadd(
        STREAM_NAME,
        {"payload": event.model_dump_json()},
        maxlen=100000,
        approximate=True
    )
    redis_client.incr("metrics:total_ingested")

    return {
        "status": "queued",
        "event_id": event.event_id,
        "stream_id": stream_id
    }

@app.post("/remediate")
def trigger_remediation(alert: dict):
    """Simulates a downstream self-healing remediation webhook with a 25% transient failure rate."""
    if random.random() < 0.25:
        raise HTTPException(
            status_code=503,
            detail="Downstream remediation orchestrator temporarily unavailable"
        )
    redis_client.incr("metrics:remediations_succeeded")
    return {
        "status": "remediated",
        "event_id": alert.get("event_id"),
        "action": f"Auto-restarted pod for {alert.get('service_name')}"
    }

@app.get("/dlq")
def inspect_dead_letter_queue(limit: int = 20):
    """Inspect failed anomaly alerts routed to the Dead-Letter Stream after 3 failed retries."""
    entries = redis_client.xrevrange(DLQ_STREAM, count=limit)
    failed_items = [
        {"dlq_id": entry_id, **fields}
        for entry_id, fields in entries
    ]
    return {
        "dlq_stream": DLQ_STREAM,
        "total_in_dlq": redis_client.xlen(DLQ_STREAM),
        "recent_failures": failed_items
    }
