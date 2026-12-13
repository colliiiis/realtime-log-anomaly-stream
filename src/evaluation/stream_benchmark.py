import json
import random
import time
from pathlib import Path

from core.schemas import LogEvent
from detector.online_ml import HybridOnlineDetector
from detector.suppressor import EscalationAwareSuppressor


def run_stream_benchmark(total_events: int = 5000) -> dict[str, float]:
    rng = random.Random(42)
    det = HybridOnlineDetector(warmup_events=30, alpha=0.08, z_threshold=3.0, clean_z_cap=1.5)
    sup = EscalationAwareSuppressor(cooldown_seconds=300.0, escalation_thresholds=(25, 100, 500))

    tp = 0
    fp = 0
    fn = 0
    tickets_emitted = 0
    t0 = time.perf_counter()

    for idx in range(total_events):
        # Inject 3 realistic incident storms (OOM, Keeper quorum loss, Latency spike)
        is_oom_storm = 1200 <= idx < 1320
        is_keeper_storm = 2800 <= idx < 2890
        is_latency_spike = 4100 <= idx < 4160
        is_true_anomaly = is_oom_storm or is_keeper_storm or is_latency_spike

        if is_oom_storm:
            ev = LogEvent(
                service_name="clickhouse-shard-0",
                level="CRITICAL",
                latency_ms=rng.uniform(450.0, 900.0),
                status_code=500,
                message=f"Code: 241 Memory limit exceeded: {rng.randint(17, 19)} GiB",
            )
        elif is_keeper_storm:
            ev = LogEvent(
                service_name="clickhouse-keeper",
                level="CRITICAL",
                latency_ms=rng.uniform(300.0, 600.0),
                status_code=503,
                message="KEEPER_EXCEPTION Code: 999 session expired quorum lost",
            )
        elif is_latency_spike:
            ev = LogEvent(
                service_name="billing-api",
                level="ERROR",
                latency_ms=rng.uniform(1400.0, 2600.0),
                status_code=504,
                message="Upstream gateway timeout waiting for query execution",
            )
        else:
            ev = LogEvent(
                service_name=rng.choice(["clickhouse-shard-0", "clickhouse-keeper", "billing-api"]),
                level="INFO",
                latency_ms=rng.uniform(12.0, 38.0),
                status_code=200,
                message="Query executed successfully in steady state",
            )

        alert = det.evaluate(ev)
        predicted = alert is not None
        if predicted and is_true_anomaly:
            tp += 1
        elif predicted and not is_true_anomaly:
            fp += 1
        elif not predicted and is_true_anomaly:
            fn += 1

        if alert is not None and sup.process(alert) is not None:
            tickets_emitted += 1

    elapsed = max(0.001, time.perf_counter() - t0)
    precision = tp / max(1, tp + fp)
    recall = tp / max(1, tp + fn)
    f1 = (2 * precision * recall) / max(1e-9, precision + recall)
    total_detected = tp + fp
    storm_suppression = (1.0 - (tickets_emitted / max(1, total_detected))) * 100.0
    noise_reduction = (1.0 - (tickets_emitted / total_events)) * 100.0

    return {
        "total_events": float(total_events),
        "throughput_events_per_sec": round(total_events / elapsed, 1),
        "anomaly_precision": round(precision, 4),
        "anomaly_recall": round(recall, 4),
        "anomaly_f1_score": round(f1, 4),
        "tickets_dispatched": float(tickets_emitted),
        "alert_storm_suppression_pct": round(storm_suppression, 2),
        "overall_noise_reduction_pct": round(noise_reduction, 2),
    }


if __name__ == "__main__":
    metrics = run_stream_benchmark(5000)
    Path("docs/stream_benchmark.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))
