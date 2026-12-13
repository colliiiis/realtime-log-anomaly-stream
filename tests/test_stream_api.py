import time

from fastapi.testclient import TestClient

from api.main import app


def test_stream_ingest_storm_suppression_and_metrics() -> None:
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200

        # Send 15 identical critical OOM events -> should trigger 1 ticket and suppress 14
        batch = {
            "events": [
                {
                    "service_name": "clickhouse-shard-0",
                    "level": "CRITICAL",
                    "latency_ms": 420.0,
                    "status_code": 500,
                    "message": f"Code: 241 Memory limit exceeded: {18 + (i % 2)} GiB",
                }
                for i in range(15)
            ]
        }
        resp = client.post("/ingest/batch", json=batch)
        assert resp.status_code == 202
        assert resp.json()["accepted"] == 15

        time.sleep(0.15)
        summary = client.get("/anomalies").json()
        assert summary["tickets_dispatched"] >= 1
        assert summary["duplicates_suppressed"] >= 14

        met = client.get("/metrics")
        assert met.status_code == 200
        assert "stream_events_ingested_total" in met.text
