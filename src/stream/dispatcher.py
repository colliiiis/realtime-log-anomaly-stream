import asyncio

import httpx

from core.config import settings
from core.schemas import RemediationTicket


class IncidentDispatcher:
    "Dispatches deduplicated anomaly tickets to Project #3 (sre-autonomous-agent)."

    def __init__(self) -> None:
        self.dispatched_count: int = 0
        self.failed_count: int = 0

    async def dispatch(self, ticket: RemediationTicket) -> bool:
        if settings.dispatcher_mode == "dry_run":
            self.dispatched_count += 1
            return True

        headers = {"X-Trace-ID": ticket.trace_id}
        payload = {"raw_log": ticket.aggregated_log}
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
