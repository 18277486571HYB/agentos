"""NoopEventIndexer: no-op EventIndexerPort for local and test environments."""

from __future__ import annotations

import logging

from agentos.domain.event import AgentEvent

LOGGER = logging.getLogger(__name__)


class NoopEventIndexer:
    """Drop-in EventIndexerPort that silently discards all index calls.

    Used in local/test environments where Elasticsearch is not available.
    """

    async def index(self, event: AgentEvent) -> None:
        LOGGER.debug(
            "NoopEventIndexer: skipping index for event_id=%s type=%s",
            event.id,
            event.event_type.value,
        )

    async def index_batch(self, events: list[AgentEvent]) -> None:
        LOGGER.debug("NoopEventIndexer: skipping batch index of %d events", len(events))
