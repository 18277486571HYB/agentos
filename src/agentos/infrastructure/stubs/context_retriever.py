"""NoopContextRetriever: stub for local dev and tests.

Always returns an empty list; triggers no ES or embedding calls.
"""

from __future__ import annotations

import uuid

from agentos.domain.event import AgentEvent


class NoopContextRetriever:
    """Stub ContextRetriever that returns no results.

    Suitable for local development where ES is not running and
    full-scan context (recent window only) is acceptable.
    """

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[AgentEvent]:
        return []
