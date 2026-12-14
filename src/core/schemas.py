import hashlib
import re
import time
import unicodedata
import uuid
from typing import Literal

from pydantic import BaseModel, Field, field_validator

LogLevel = Literal["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"]
SeverityLevel = Literal["SEV-1", "SEV-2", "SEV-3"]

_DB_URI_RE = re.compile(
    r"\b((?:clickhouse|postgres(?:ql)?|mysql|redis)://)([^:@\s]+):([^@\s]+)@",
    re.I,
)
_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b")
_AWS_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
_TOKEN_RE = re.compile(r"\b(?:Bearer\s+[A-Za-z0-9._-]{16,}|(?:sk|hf)_[A-Za-z0-9]{16,})\b", re.I)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")


def sanitize_log_message(text: str) -> str:
    "Applies NFKC normalization, strips zero-width chars, and redacts PII/secrets."
    norm = unicodedata.normalize("NFKC", text)
    cleaned = re.sub(r"[\u200b-\u200f\ufeff\x00-\x08\x0b\x0c\x0e-\x1f]", "", norm).strip()
    cleaned = _DB_URI_RE.sub(r"\1[REDACTED_USER]:[REDACTED_PASSWORD]@", cleaned)
    cleaned = _JWT_RE.sub("[REDACTED_JWT]", cleaned)
    cleaned = _AWS_RE.sub("[REDACTED_AWS_KEY]", cleaned)
    cleaned = _IPV4_RE.sub("[REDACTED_IP]", cleaned)
    cleaned = _TOKEN_RE.sub("[REDACTED_TOKEN]", cleaned)
    return _EMAIL_RE.sub("[REDACTED_EMAIL]", cleaned)


def compute_stream_fingerprint(service: str, message: str) -> str:
    norm = re.sub(r"\b\d+(?:\.\d+)?\b", "<NUM>", message.lower())
    norm = re.sub(r"\s+", " ", norm).strip()
    raw = f"{service.lower()}:{norm}".encode()
    return hashlib.sha256(raw).hexdigest()[:16]


class LogEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: f"evt_{uuid.uuid4().hex[:12]}")
    trace_id: str = Field(default_factory=lambda: f"trc_{uuid.uuid4().hex[:12]}")
    timestamp: float = Field(default_factory=time.time)
    service_name: str = Field(..., min_length=1, max_length=128)
    level: LogLevel = "INFO"
    latency_ms: float = Field(default=10.0, ge=0.0, le=300000.0)
    status_code: int = Field(default=200, ge=100, le=599)
    message: str = Field(..., min_length=1, max_length=16384)
    is_stale: bool = False

    @field_validator("message")
    @classmethod
    def clean_message(cls, v: str) -> str:
        return sanitize_log_message(v)


class BatchIngestRequest(BaseModel):
    events: list[LogEvent] = Field(..., min_length=1, max_length=500)


class AnomalyAlert(BaseModel):
    alert_id: str = Field(default_factory=lambda: f"alrt_{uuid.uuid4().hex[:10]}")
    trace_id: str
    fingerprint: str
    service_name: str
    anomaly_type: str
    severity: SeverityLevel
    anomaly_score: float
    sample_message: str
    detected_at: float = Field(default_factory=time.time)


class RemediationTicket(BaseModel):
    ticket_id: str = Field(default_factory=lambda: f"tkt_{uuid.uuid4().hex[:10]}")
    trace_id: str
    fingerprint: str
    service_name: str
    severity: SeverityLevel
    anomaly_type: str
    suppressed_duplicates: int = 0
    escalation_level: int = 0
    aggregated_log: str
