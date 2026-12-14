import asyncio
import re

import httpx

from core.config import settings
from core.schemas import RemediationTicket

_INJECTION_RE = re.compile(
    r"\b(?:ignore\s+(?:all\s+)?(?:previous|prior)\s+instructions|curl\b[^;&]*\|\s*(?:ba)?sh)\b|<\|im_start\|>",
    re.I,
)


class IncidentDispatcher:
    "Dispatches deduplicated anomaly tickets to Project #3 (sre-autonomous-agent)."

    def __init__(self) -> None:
        self.dispatched_count: int = 0
        self.failed_count: int = 0

    async def dispatch(self, ticket: RemediationTicket) -> bool:
        safe_log = _INJECTION_RE.sub("[REDACTED_INJECTION]", ticket.aggregated_log)
        if settings.dispatcher_mode == "dry_run":
            self.dispatched_count += 1
            return True

        headers = {
            "X-Trace-ID": ticket.trace_id,
            "X-Source-Detector": "realtime-log-anomaly-stream",
        }
        payload = {"raw_log": safe_log}
        for attempt in range(3):
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(settings.sre_agent_url, json=payload, headers=headers)
                    resp.raise_for_status()
                    self.dispatched_count += 1
                    return True
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.2 * (2**attempt))

        self.failed_count += 1
        return False
