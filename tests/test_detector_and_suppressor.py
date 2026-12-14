import time

from core.schemas import LogEvent
from detector.online_ml import HybridOnlineDetector
from detector.suppressor import EscalationAwareSuppressor


def test_warmup_and_boiled_frog_protection() -> None:
    det = HybridOnlineDetector(warmup_events=10, z_threshold=3.0, clean_z_cap=1.5)
    for _ in range(12):
        res = det.evaluate(
            LogEvent(service_name="api", level="INFO", latency_ms=20.0, message="OK")
        )
        assert res is None

    # Gray zone drift (elevated latency) must NOT poison baseline
    for _ in range(15):
        det.evaluate(LogEvent(service_name="api", level="INFO", latency_ms=55.0, message="Slow"))

    # Sudden spike still triggers despite gradual gray-zone drift
    spike = det.evaluate(
        LogEvent(
            service_name="api", level="ERROR", latency_ms=950.0, status_code=503, message="Timeout"
        )
    )
    assert spike is not None
    assert spike.anomaly_score >= 3.0


def test_fast_path_and_exponential_escalation_suppressor() -> None:
    det = HybridOnlineDetector(warmup_events=50)
    sup = EscalationAwareSuppressor(cooldown_seconds=300.0, escalation_thresholds=(3, 10))

    emitted = []
    for i in range(12):
        ev = LogEvent(
            service_name="clickhouse",
            level="CRITICAL",
            message=f"Code: 241 Memory limit exceeded: {18 + i} GiB",
        )
        alert = det.evaluate(ev)
        assert alert is not None
        tkt = sup.process(alert)
        if tkt is not None:
            emitted.append(tkt)

    # 1 initial + 1 escalation at dup #3 + 1 at dup #10 = 3 tickets
    assert len(emitted) == 3
    assert emitted[1].suppressed_duplicates == 3
    assert emitted[2].suppressed_duplicates == 10


def test_stale_event_skipped_and_pii_masked() -> None:
    det = HybridOnlineDetector()
    old_ev = LogEvent(
        timestamp=time.time() - 600,
        service_name="db",
        level="CRITICAL",
        message="OOMKilled clickhouse://admin:secret@10.0.0.5:9000",
    )
    assert "[REDACTED_PASSWORD]" in old_ev.message
    assert det.evaluate(old_ev) is None
    assert old_ev.is_stale is True


def test_red_team_cardinality_cap_and_pii_email_token_masking() -> None:
    ev = LogEvent(
        service_name="auth",
        level="ERROR",
        message="Failed login for user@example.com with Bearer sk_live_1234567890abcdef1234",
    )
    assert "[REDACTED_EMAIL]" in ev.message
    assert "[REDACTED_TOKEN]" in ev.message

    det = HybridOnlineDetector()
    for i in range(1050):
        det.evaluate(LogEvent(service_name=f"spoof_svc_{i}", message="ping"))
    assert len(det._services) <= 1000
