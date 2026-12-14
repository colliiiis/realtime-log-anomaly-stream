import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from core.config import settings
from core.schemas import BatchIngestRequest, LogEvent
from detector.online_ml import HybridOnlineDetector
from detector.suppressor import EscalationAwareSuppressor
from stream.broker import BoundedAsyncBroker, QueueFullBackpressureError
from stream.dispatcher import IncidentDispatcher

EVENTS_INGESTED = Counter("stream_events_ingested_total", "Total log events received")
ANOMALIES_DETECTED = Counter("stream_anomalies_detected_total", "Total anomalies detected")
DUPLICATES_SUPPRESSED = Counter(
    "stream_duplicates_suppressed_total", "Alert storm duplicates suppressed"
)
TICKETS_DISPATCHED = Counter("stream_tickets_dispatched_total", "Tickets forwarded to SRE Agent")
BACKPRESSURE_REJECTS = Counter("stream_backpressure_rejects_total", "Events rejected with 429")
QUEUE_DEPTH = Gauge("stream_queue_depth", "Current buffered events in async queue")

broker = BoundedAsyncBroker(maxsize=settings.queue_max_size)
detector = HybridOnlineDetector(
    warmup_events=settings.warmup_events,
    alpha=settings.ewma_alpha,
    z_threshold=settings.anomaly_z_threshold,
    clean_z_cap=settings.clean_baseline_z_cap,
    max_age_sec=settings.max_event_age_seconds,
)
suppressor = EscalationAwareSuppressor(cooldown_seconds=settings.cooldown_seconds)
dispatcher = IncidentDispatcher()


async def _process_single_event(ev: LogEvent) -> None:
    alert = detector.evaluate(ev)
    if alert is None:
        return
    ANOMALIES_DETECTED.inc()
    broker.record_anomaly(alert)
    ticket = suppressor.process(alert)
    if ticket is None:
        DUPLICATES_SUPPRESSED.inc()
        return
    broker.record_ticket(ticket)
    ok = await dispatcher.dispatch(ticket)
    if ok:
        TICKETS_DISPATCHED.inc()
    else:
        broker.dead_letter_tickets.appendleft(ticket)


async def _stream_worker() -> None:
    while True:
        ev = await broker.raw_logs.get()
        try:
            await _process_single_event(ev)
        finally:
            broker.raw_logs.task_done()
            QUEUE_DEPTH.set(broker.raw_logs.qsize())


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    worker_task = asyncio.create_task(_stream_worker())
    try:
        yield
    finally:
        worker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker_task


app = FastAPI(
    title="Real-Time Log Stream & Online ML Anomaly Detector", version="1.0.0", lifespan=lifespan
)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "queue_depth": broker.raw_logs.qsize()}


@app.get("/metrics")
def metrics() -> Response:
    QUEUE_DEPTH.set(broker.raw_logs.qsize())
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/ingest", status_code=202)
def ingest_single(event: LogEvent) -> dict[str, str]:
    try:
        broker.publish_raw(event)
        EVENTS_INGESTED.inc()
        QUEUE_DEPTH.set(broker.raw_logs.qsize())
        return {"status": "accepted", "event_id": event.event_id, "trace_id": event.trace_id}
    except QueueFullBackpressureError as exc:
        BACKPRESSURE_REJECTS.inc()
        raise HTTPException(
            status_code=429,
            detail="Stream queue saturated: backpressure active",
            headers={"Retry-After": "1"},
        ) from exc


@app.post("/ingest/batch", status_code=202)
def ingest_batch(batch: BatchIngestRequest) -> dict[str, int]:
    accepted = 0
    for ev in batch.events:
        try:
            broker.publish_raw(ev)
            accepted += 1
            EVENTS_INGESTED.inc()
        except QueueFullBackpressureError as exc:
            BACKPRESSURE_REJECTS.inc()
            QUEUE_DEPTH.set(broker.raw_logs.qsize())
            raise HTTPException(
                status_code=429,
                detail=f"Stream queue saturated after {accepted} events",
                headers={"Retry-After": "1"},
            ) from exc
    QUEUE_DEPTH.set(broker.raw_logs.qsize())
    return {"accepted": accepted}


@app.get("/anomalies")
def list_anomalies() -> dict[str, Any]:
    total_anomalies = len(broker.recent_anomalies)
    suppressed = suppressor.total_suppressed
    noise_reduction = 0.0
    if detector.total_processed > 0:
        dispatched = dispatcher.dispatched_count
        noise_reduction = round((1.0 - (dispatched / detector.total_processed)) * 100.0, 2)
    return {
        "total_events_processed": detector.total_processed,
        "stale_events_skipped": detector.total_stale_skipped,
        "tickets_dispatched": dispatcher.dispatched_count,
        "duplicates_suppressed": suppressed,
        "noise_reduction_rate_pct": noise_reduction,
        "recent_anomalies_count": total_anomalies,
        "recent_tickets": [t.model_dump() for t in list(broker.recent_tickets)[:10]],
    }


@app.get("/dlq")
def list_dead_letter_tickets() -> dict[str, Any]:
    return {
        "failed_count": dispatcher.failed_count,
        "dlq_size": len(broker.dead_letter_tickets),
        "tickets": [t.model_dump() for t in list(broker.dead_letter_tickets)[:20]],
    }
