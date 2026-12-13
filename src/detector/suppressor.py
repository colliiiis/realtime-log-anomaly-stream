import time
from dataclasses import dataclass

from core.schemas import AnomalyAlert, RemediationTicket


@dataclass
class _WindowRecord:
    opened_at: float
    suppressed_count: int = 0
    next_threshold_idx: int = 0


class EscalationAwareSuppressor:
    "Suppresses alert storms using cooldown windows and exponential escalation thresholds."

    def __init__(
        self,
        cooldown_seconds: float = 300.0,
        escalation_thresholds: tuple[int, ...] = (25, 100, 500),
    ) -> None:
        self.cooldown_seconds = cooldown_seconds
        self.escalation_thresholds = escalation_thresholds
        self._windows: dict[str, _WindowRecord] = {}
        self.total_suppressed: int = 0

    def _evict_expired(self, now: float) -> None:
        if len(self._windows) > 5000:
            self._windows = {
                k: v
                for k, v in self._windows.items()
                if (now - v.opened_at) < self.cooldown_seconds
            }

    def process(self, alert: AnomalyAlert) -> RemediationTicket | None:
        now = time.monotonic()
        self._evict_expired(now)
        rec = self._windows.get(alert.fingerprint)

        if rec is None or (now - rec.opened_at) >= self.cooldown_seconds:
            self._windows[alert.fingerprint] = _WindowRecord(opened_at=now)
            return RemediationTicket(
                trace_id=alert.trace_id,
                fingerprint=alert.fingerprint,
                service_name=alert.service_name,
                severity=alert.severity,
                anomaly_type=alert.anomaly_type,
                suppressed_duplicates=0,
                escalation_level=0,
                aggregated_log=f"[{alert.severity}] {alert.service_name}: {alert.sample_message}",
            )

        rec.suppressed_count += 1
        self.total_suppressed += 1

        if rec.next_threshold_idx < len(self.escalation_thresholds):
            target = self.escalation_thresholds[rec.next_threshold_idx]
            if rec.suppressed_count >= target:
                rec.next_threshold_idx += 1
                return RemediationTicket(
                    trace_id=alert.trace_id,
                    fingerprint=alert.fingerprint,
                    service_name=alert.service_name,
                    severity="SEV-1",
                    anomaly_type=f"{alert.anomaly_type}_ESCALATED",
                    suppressed_duplicates=rec.suppressed_count,
                    escalation_level=rec.next_threshold_idx,
                    aggregated_log=(
                        f"[ESCALATION x{rec.suppressed_count}] {alert.service_name}: "
                        f"{alert.sample_message}"
                    ),
                )

        return None
