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

## Streaming Benchmark (5,000 Events, 3 Injected Incident Storms)

- **Throughput:** 9,888.8 events/sec (O(1) vectorized NumPy EWMA without blocking event loop)
- **Anomaly Precision / Recall / F1:** 100.0% / 100.0% / 1.000 (0 false positives with Boiled-Frog Guard)
- **Alert Storm Suppression Rate:** 97.41% (270 storm alerts collapsed into 7 escalated tickets)
- **Overall Noise Reduction Rate:** 99.86% (only 7 actionable tickets sent to LLM agent out of 5,000 logs)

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

## Configuration

- `STREAM_BACKEND`: `memory` (default) or `kafka` (Redpanda)
- `DISPATCHER_MODE`: `dry_run` (default) or `live` (forwards to Project #3 :8002)
- `ANOMALY_Z_THRESHOLD`: Multivariate EWMA Z-score alert threshold (`3.0`)
- `CLEAN_BASELINE_Z_CAP`: Boiled-frog guard cap for baseline updates (`1.5`)

## Security & License

Hardened against Boiled-Frog model poisoning, Escalation Storms, OOM queue floods, and PII leaks (see [SECURITY.md](SECURITY.md)). Licensed under [Apache 2.0](LICENSE).
