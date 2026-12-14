# Security Policy — Real-Time Log Stream & Online ML Anomaly Detector

| Attack Vector | Mitigation Control | Module |
| :--- | :--- | :--- |
| Boiled-Frog Model Poisoning | Clean Baseline Buffer isolates EWMA updates strictly to Z-Score < 1.5 | src/detector/online_ml.py |
| Escalation Storm DoS | Exponential escalation thresholds (25, 100, 500) + bounded window eviction | src/detector/suppressor.py |
| Ingestion Flood / OOM DoS | Batch cap (max 500 events) + bounded asyncio.Queue (5000) with HTTP 429 backpressure | src/api/main.py |
| Secret Leakage & Stale Replay | NFKC normalization, PII/credential redaction & max_event_age_seconds=300 replay filter | src/core/schemas.py |
| Slow Baseline Drift Poisoning | Anchor baseline clamp (0.5x..2.5x) prevents gradual EWMA blinding | src/detector/online_ml.py |
| Service Cardinality OOM DoS | Bounded service stats registry (max 1,000 services with LRU eviction) | src/detector/online_ml.py |
| Indirect Injection & Ticket Loss | Injection redaction before SRE Agent dispatch + Dead Letter Queue (/dlq) | src/stream/dispatcher.py |
