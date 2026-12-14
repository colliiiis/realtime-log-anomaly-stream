import math
import re
import time
from dataclasses import dataclass

import numpy as np

from core.schemas import AnomalyAlert, LogEvent, SeverityLevel, compute_stream_fingerprint

_CRITICAL_FAST_PATH: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"\b(?:code:\s*241|oomkilled|out of memory|exit code 137)\b", re.I),
        "OOM_MEMORY_SPIKE",
    ),
    (re.compile(r"\b(?:keeper_exception|code:\s*999|quorum lost)\b", re.I), "KEEPER_QUORUM_LOSS"),
    (re.compile(r"\b(?:code:\s*516|authentication failed)\b", re.I), "AUTH_BRUTEFORCE_SPIKE"),
)

_LEVEL_WEIGHT: dict[str, float] = {
    "DEBUG": 0.0,
    "INFO": 0.1,
    "WARN": 0.5,
    "ERROR": 1.0,
    "CRITICAL": 1.5,
}


@dataclass
class _ServiceStats:
    seen_count: int = 0
    mean: np.ndarray | None = None
    var: np.ndarray | None = None
    anchor_mean: np.ndarray | None = None


class HybridOnlineDetector:
    "O(1) Multivariate EWMA Z-Score + Rule-Assisted Fast-Path with Boiled-Frog Guard."

    def __init__(
        self,
        warmup_events: int = 30,
        alpha: float = 0.08,
        z_threshold: float = 3.0,
        clean_z_cap: float = 1.5,
        max_age_sec: float = 300.0,
    ) -> None:
        self.warmup_events = warmup_events
        self.alpha = alpha
        self.z_threshold = z_threshold
        self.clean_z_cap = clean_z_cap
        self.max_age_sec = max_age_sec
        self._services: dict[str, _ServiceStats] = {}
        self.total_processed: int = 0
        self.total_stale_skipped: int = 0

    def _extract_features(self, event: LogEvent) -> np.ndarray:
        err_flag = 1.0 if event.level in ("ERROR", "CRITICAL") else 0.0
        s5xx_flag = 1.0 if event.status_code >= 500 else 0.0
        lat_log = math.log1p(event.latency_ms)
        lvl_w = _LEVEL_WEIGHT.get(event.level, 0.1)
        return np.array([err_flag, s5xx_flag, lat_log, lvl_w], dtype=np.float64)

    def evaluate(self, event: LogEvent) -> AnomalyAlert | None:
        self.total_processed += 1
        if event.is_stale or (time.time() - event.timestamp) > self.max_age_sec:
            event.is_stale = True
            self.total_stale_skipped += 1
            return None

        fp = compute_stream_fingerprint(event.service_name, event.message)

        for pat, a_type in _CRITICAL_FAST_PATH:
            if pat.search(event.message):
                return AnomalyAlert(
                    trace_id=event.trace_id,
                    fingerprint=fp,
                    service_name=event.service_name,
                    anomaly_type=a_type,
                    severity="SEV-1",
                    anomaly_score=9.9,
                    sample_message=event.message,
                )

        vec = self._extract_features(event)
        st = self._services.get(event.service_name)
        if st is None:
            if len(self._services) >= 1000:
                oldest_key = next(iter(self._services))
                self._services.pop(oldest_key, None)
            st = _ServiceStats(
                seen_count=1,
                mean=vec.copy(),
                anchor_mean=vec.copy(),
                var=np.array([0.05, 0.05, 0.25, 0.05], dtype=np.float64),
            )
            self._services[event.service_name] = st
            return None

        assert st.mean is not None and st.var is not None
        min_std = np.array([0.15, 0.15, 0.45, 0.15], dtype=np.float64)
        std = np.maximum(np.sqrt(st.var), min_std)
        z_scores = np.abs(vec - st.mean) / std
        max_z = float(np.max(z_scores))

        if st.seen_count < self.warmup_events:
            st.seen_count += 1
            self._update_ewma(st, vec)
            return None

        if max_z < self.clean_z_cap:
            st.seen_count += 1
            self._update_ewma(st, vec)
            return None

        if max_z >= self.z_threshold:
            a_type = (
                "LATENCY_DEGRADATION" if int(np.argmax(z_scores)) == 2 else "MULTIVARIATE_SPIKE"
            )
            sev: SeverityLevel = "SEV-1" if max_z >= (self.z_threshold * 1.8) else "SEV-2"
            return AnomalyAlert(
                trace_id=event.trace_id,
                fingerprint=fp,
                service_name=event.service_name,
                anomaly_type=a_type,
                severity=sev,
                anomaly_score=round(max_z, 2),
                sample_message=event.message,
            )

        return None

    def _update_ewma(self, st: _ServiceStats, vec: np.ndarray) -> None:
        assert st.mean is not None and st.var is not None
        diff = vec - st.mean
        candidate_mean = st.mean + self.alpha * diff
        if st.anchor_mean is not None:
            candidate_mean = np.clip(
                candidate_mean, st.anchor_mean * 0.5, np.maximum(st.anchor_mean * 2.5, 1.5)
            )
        st.mean = candidate_mean
        st.var = (1.0 - self.alpha) * (st.var + self.alpha * (diff**2))
