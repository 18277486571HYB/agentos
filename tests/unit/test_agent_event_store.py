from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from agentos.application.agent_event_store import (
    FallbackAgentEventStoreReader,
    event_from_source,
)
from agentos.domain.event import AgentEvent, EventType


def _event(sequence: int, *, content: str = "x") -> AgentEvent:
    return AgentEvent(
        id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=uuid.UUID("00000000-0000-0000-0000-000000000001"),
        task_id=None,
        event_type=EventType.USER_MESSAGE,
        payload={"content": content},
        schema_version=1,
        sequence=sequence,
        step_index=None,
        correlation_id=None,
        occurred_at=datetime.now(UTC),
    )


class _Reader:
    def __init__(self, events: list[AgentEvent], latest: int | None = None) -> None:
        self.events = events
        self.latest = (
            latest if latest is not None else (events[-1].sequence if events else None)
        )
        self.calls = 0
        self.fail = False

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        self.calls += 1
        if self.fail:
            raise RuntimeError("unavailable")
        return [
            event
            for event in self.events
            if after_sequence is None or (event.sequence or 0) > after_sequence
        ]

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        if self.fail:
            raise RuntimeError("unavailable")
        return self.latest


@pytest.mark.asyncio
async def test_fallback_uses_es_when_sequences_match() -> None:
    session_id = _event(1).session_id
    es = _Reader([_event(1), _event(2)])
    pg = _Reader([_event(1, content="pg-1"), _event(2, content="pg-2")])
    reader = FallbackAgentEventStoreReader(es, pg)

    result = await reader.load_session_events(session_id, "tenant-a")

    assert [event.payload["content"] for event in result] == ["x", "x"]
    assert pg.calls == 0


@pytest.mark.asyncio
async def test_fallback_uses_postgres_when_es_lags() -> None:
    session_id = _event(1).session_id
    es = _Reader([_event(1)])
    pg = _Reader([_event(1, content="pg-1"), _event(2, content="pg-2")])
    reader = FallbackAgentEventStoreReader(es, pg)

    result = await reader.load_session_events(session_id, "tenant-a")

    assert [event.payload["content"] for event in result] == ["pg-1", "pg-2"]
    assert pg.calls == 1


@pytest.mark.asyncio
async def test_fallback_uses_postgres_when_es_fails() -> None:
    session_id = _event(1).session_id
    es = _Reader([])
    es.fail = True
    pg = _Reader([_event(1, content="pg")])
    reader = FallbackAgentEventStoreReader(es, pg)

    result = await reader.load_session_events(session_id, "tenant-a")

    assert result[0].payload["content"] == "pg"


def test_event_from_source_requires_complete_payload() -> None:
    source: dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "tenant_id": "tenant-a",
        "session_id": str(uuid.uuid4()),
        "event_type": "user_message",
        "sequence": 1,
        "occurred_at": datetime.now(UTC).isoformat(),
    }
    assert event_from_source(source) is None


def test_event_from_source_restores_full_event() -> None:
    event = _event(3, content="hello")
    source = {
        "event_id": str(event.id),
        "tenant_id": event.tenant_id,
        "session_id": str(event.session_id),
        "task_id": None,
        "event_type": event.event_type.value,
        "schema_version": event.schema_version,
        "sequence": event.sequence,
        "step_index": event.step_index,
        "correlation_id": event.correlation_id,
        "occurred_at": event.occurred_at.isoformat(),
        "payload": event.payload,
    }
    restored = event_from_source(source)
    assert restored is not None
    assert restored.payload == {"content": "hello"}
    assert restored.sequence == 3
