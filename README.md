# Real-Time Log Stream & Online ML Anomaly Detector

[![CI Pipeline](https://github.com/colliiiis/realtime-log-anomaly-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/colliiiis/realtime-log-anomaly-stream/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688.svg)
![Streaming](https://img.shields.io/badge/Stream-AsyncIO_&_Redpanda-orange.svg)
![Code Style: Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)
![Type Checked: Mypy](https://img.shields.io/badge/type%20checked-mypy_strict-blue.svg)

**Tech Stack:** Python 3.11+ · FastAPI · NumPy Multivariate EWMA · AsyncIO / Redpanda · Prometheus · Docker Compose

High-throughput **Streaming Ingestion & Online ML Anomaly Detection** service that filters infrastructure log noise in real time (< 0.1 ms/event) and dispatches deduplicated, escalated incidents with end-to-end `X-Trace-ID` into [sre-autonomous-agent](https://github.com/colliiiis/sre-autonomous-agent).

## End-to-End 5-Project Platform Architecture

```mermaid
flowchart TD
    A[Raw Log Stream<br/>POST /ingest] --> B[Online ML Detector<br/>EWMA + Fast-Path]
    B -->|Noise 99.8%| C[Filtered Out<br/>Zero LLM Cost]
    B -->|Anomaly Z >= 3| D[Storm Suppressor<br/>25 / 100 / 500]
    D --> E[SRE Agent #3<br/>LangGraph + MCP]
    E --> F[Triage #2 & RAG #1<br/>via Gateway #4]
```

## Streaming Benchmark (5,000 Events)

| Metric | Result | Notes |
| :--- | :---: | :--- |
| Throughput | 5,036.1 events/sec | O(1) NumPy EWMA |
| Precision / Recall / F1 | 100% / 100% / 1.00 | Synthetic 5k stream |
| Storm Suppression | 97.41% | 270 alerts -> 7 tickets |
| Noise Reduction | 99.86% | 4,993/5,000 filtered |

> Evaluated on a 5,000-event synthetic replay benchmark with 3 injected fault patterns; real-world noisy logs require per-service calibration.

## API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| POST | `/ingest` | Ingest single log event |
| POST | `/ingest/batch` | Ingest up to 500 events |
| GET | `/anomalies` | View alerts and noise stats |
| GET | `/dlq` | Inspect dead-letter queue |
| GET | `/metrics` | Prometheus OpenMetrics |

## Limitations & Future Roadmap

- Synthetic benchmark assumes stationary noise; production requires per-service calibration.
- In-memory queue suits single-node setups; switch to Redpanda mode for multi-replica scale.

## Live API Demo

![Swagger UI](docs/swagger_ui.png)

## Quickstart

```bash
pip install -r requirements.txt
ruff check src tests && mypy src tests && pytest
PYTHONPATH=src python src/evaluation/stream_benchmark.py
PYTHONPATH=src uvicorn api.main:app --host 127.0.0.1 --port 8004
```

## Repository Structure

```text
realtime-log-anomaly-stream/
├── .github/workflows/ci.yml   # Automated Ruff, Mypy --strict & Pytest CI
├── docs/                      # Swagger UI screenshot & 5,000-event benchmark JSON
├── src/
│   ├── api/                   # FastAPI ingestion (/ingest, /batch, /anomalies, /metrics)
│   ├── core/                  # Pydantic schemas, NFKC PII redactor & settings
│   ├── detector/              # Multivariate EWMA detector & Escalation suppressor
│   ├── evaluation/            # 5,000-event synthetic stream benchmark runner
│   └── stream/                # Bounded async broker, Redpanda adapter & dispatcher
├── tests/                     # Unit, detector, suppressor & API integration tests
├── docker-compose.yml         # Redpanda + Stream Detector stack
├── Dockerfile                 # Production container image
├── LICENSE                    # Apache 2.0 License
└── SECURITY.md                # Threat model & streaming hardening controls
```

## 5-Project Ecosystem Navigation

| Service | Port | Role & Repository |
| :--- | :---: | :--- |
| 1. Knowledge RAG | 8001 | [rag-eval-engine](https://github.com/colliiiis/rag-eval-engine) |
| 2. Incident Triage | 8000 | [aiops-incident-triage](https://github.com/colliiiis/aiops-incident-triage) |
| 3. SRE Orchestrator | 8002 | [sre-autonomous-agent](https://github.com/colliiiis/sre-autonomous-agent) |
| 4. AI Gateway | 8003 | [llm-gateway-serving](https://github.com/colliiiis/llm-gateway-serving) |
| 5. Stream Detector | 8004 | **realtime-log-anomaly-stream** (this repo) |

## Configuration

| Variable | Description | Default |
| :--- | :--- | :--- |
| `STREAM_BACKEND` | Broker mode: memory or kafka (Redpanda) | `memory` |
| `DISPATCHER_MODE` | Forwarding mode: dry_run or live (:8002) | `dry_run` |
| `ANOMALY_Z_THRESHOLD` | Multivariate EWMA Z-score alert threshold | `3.0` |
| `CLEAN_BASELINE_Z_CAP` | Boiled-frog guard cap for baseline updates | `1.5` |

## Security & License

Hardened against Boiled-Frog model poisoning, Escalation Storms, OOM queue floods, and PII leaks (see [SECURITY.md](SECURITY.md)). Licensed under [Apache 2.0](LICENSE).
