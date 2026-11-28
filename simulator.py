import random
from datetime import datetime, timedelta
import pandas as pd

def generate_gateway_telemetry(num_rows=5000, anomaly_ratio=0.05):
    random.seed(42)
    services = ["auth-service", "payment-gateway", "order-service", "inventory-api", "notification-worker"]
    regions = ["ap-south-1a", "ap-south-1b"]
    start_time = datetime.now() - timedelta(hours=24)
    records = []

    for i in range(num_rows):
        is_anomaly = 1 if random.random() < anomaly_ratio else 0
        service = random.choice(services)
        region = random.choice(regions)
        timestamp = (start_time + timedelta(seconds=i * 15)).isoformat()

        if is_anomaly == 0:
            # Healthy microservice gateway traffic
            latency_ms = max(25.0, round(random.gauss(140, 35), 2))
            payload_kb = round(random.uniform(2.0, 45.0), 2)
            retry_count = random.choices([0, 1, 2], weights=[0.93, 0.06, 0.01])[0]
            cpu_util_pct = round(random.uniform(18.0, 58.0), 1)
            status_code = 200
        else:
            # Infrastructure anomalies: latency spike, retry storm, or 5xx pod failure
            incident = random.choice(["latency_spike", "retry_storm", "pod_5xx"])
            if incident == "latency_spike":
                latency_ms = round(random.uniform(1500, 4500), 2)
                payload_kb = round(random.uniform(10.0, 120.0), 2)
                retry_count = random.randint(1, 3)
                cpu_util_pct = round(random.uniform(75.0, 98.0), 1)
                status_code = 200
            elif incident == "retry_storm":
                latency_ms = round(random.uniform(800, 2000), 2)
                payload_kb = round(random.uniform(5.0, 60.0), 2)
                retry_count = random.randint(4, 7)
                cpu_util_pct = round(random.uniform(80.0, 99.0), 1)
                status_code = 429
            else:
                latency_ms = round(random.uniform(1000, 3200), 2)
                payload_kb = round(random.uniform(1.0, 15.0), 2)
                retry_count = random.randint(3, 6)
                cpu_util_pct = round(random.uniform(85.0, 100.0), 1)
                status_code = random.choice([500, 502, 503])

        records.append({
            "timestamp": timestamp,
            "service_name": service,
            "region": region,
            "latency_ms": latency_ms,
            "payload_kb": payload_kb,
            "retry_count": retry_count,
            "cpu_util_pct": cpu_util_pct,
            "status_code": status_code,
            "is_anomaly": is_anomaly
        })

    df = pd.DataFrame(records)
    df.to_csv("gateway_telemetry.csv", index=False)
    print(f"Generated {len(df)} events ({df['is_anomaly'].sum()} anomalies) -> gateway_telemetry.csv")

if __name__ == "__main__":
    generate_gateway_telemetry()
