import asyncio
from collections import deque

from core.config import settings
from core.schemas import AnomalyAlert, LogEvent, RemediationTicket


class QueueFullBackpressureError(Exception):
    "Raised when raw ingestion queue hits maxsize under traffic burst."


class BoundedAsyncBroker:
    "In-memory topic broker with strict backpressure and bounded ring histories."

    def __init__(self, maxsize: int = 5000) -> None:
        self.raw_logs: asyncio.Queue[LogEvent] = asyncio.Queue(maxsize=maxsize)
        self.recent_anomalies: deque[AnomalyAlert] = deque(maxlen=200)
        self.recent_tickets: deque[RemediationTicket] = deque(maxlen=200)
        self.dead_letter_tickets: deque[RemediationTicket] = deque(maxlen=200)
        self.backpressure_rejects: int = 0

    def publish_raw(self, event: LogEvent) -> None:
        try:
            self.raw_logs.put_nowait(event)
        except asyncio.QueueFull as exc:
            self.backpressure_rejects += 1
            raise QueueFullBackpressureError("Ingestion queue full: backpressure 429") from exc

    def record_anomaly(self, alert: AnomalyAlert) -> None:
        self.recent_anomalies.appendleft(alert)

    def record_ticket(self, ticket: RemediationTicket) -> None:
        self.recent_tickets.appendleft(ticket)


class RedpandaKafkaAdapter:
    "Optional Redpanda/Kafka producer wrapper when STREAM_BACKEND=kafka."

    def __init__(self) -> None:
        self.bootstrap_servers = settings.kafka_bootstrap_servers
        self.topic_raw = "raw-infrastructure-logs"
        self.topic_anomalies = "detected-anomalies"
        self.topic_tickets = "remediation-tickets"
