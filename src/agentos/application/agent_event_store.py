"""AgentEventStore reader implementations backed by Elasticsearch and PostgreSQL."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.ports import AgentEventStoreReader

LOGGER = logging.getLogger(__name__)


def _parse_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        parsed = datetime.fromisoformat(str(value))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except (TypeError, ValueError):
        return datetime.now(UTC)


def event_from_source(source: dict[str, Any]) -> AgentEvent | None:
    """把 ES 完整事件投影还原为 AgentEvent；旧不完整文档返回 None。"""
    try:
        payload = source.get("payload")
        if not isinstance(payload, dict):
            return None
        return AgentEvent(
            id=uuid.UUID(str(source["event_id"])),
            tenant_id=str(source["tenant_id"]),
            session_id=uuid.UUID(str(source["session_id"])),
            task_id=uuid.UUID(str(source["task_id"])) if source.get("task_id") else None,
            event_type=EventType(str(source["event_type"])),
            payload=payload,
            schema_version=int(source.get("schema_version", 1)),
            sequence=int(source["sequence"]),
            step_index=(
                int(source["step_index"]) if source.get("step_index") is not None else None
            ),
            correlation_id=source.get("correlation_id"),
            occurred_at=_parse_datetime(source.get("occurred_at")),
        )
    except (KeyError, TypeError, ValueError) as exc:
        LOGGER.warning("忽略无法还原的 ES 事件文档：%s", exc)
        return None


class ElasticsearchAgentEventStoreReader(AgentEventStoreReader):
    """从完整 AgentEvent ES 投影读取会话事件。"""

    def __init__(self, es_client: Any, *, index_name: str = "agentos_events") -> None:
        self._es = es_client
        self._index = index_name

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        filters: list[dict[str, Any]] = [
            {"term": {"session_id": str(session_id)}},
            {"term": {"tenant_id": tenant_id}},
        ]
        if after_sequence is not None:
            filters.append({"range": {"sequence": {"gt": after_sequence}}})
        response = await self._es.search(
            index=self._index,
            body={
                "size": 10_000,
                "query": {"bool": {"filter": filters}},
                "sort": [{"sequence": "asc"}],
            },
        )
        events = [
            event
            for hit in response.get("hits", {}).get("hits", [])
            if (event := event_from_source(hit.get("_source", {}))) is not None
        ]
        return events

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        response = await self._es.search(
            index=self._index,
            body={
                "size": 1,
                "query": {
                    "bool": {
                        "filter": [
                            {"term": {"session_id": str(session_id)}},
                            {"term": {"tenant_id": tenant_id}},
                        ]
                    }
                },
                "sort": [{"sequence": "desc"}],
                "_source": ["sequence"],
            },
        )
        hits = response.get("hits", {}).get("hits", [])
        if not hits:
            return None
        value = hits[0].get("_source", {}).get("sequence")
        return int(value) if value is not None else None


class FallbackAgentEventStoreReader(AgentEventStoreReader):
    """ES 主读、PostgreSQL 兜底的 AgentEventReader。"""

    def __init__(self, primary: AgentEventStoreReader, fallback: AgentEventStoreReader) -> None:
        self._primary = primary
        self._fallback = fallback

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        try:
            primary_latest = await self._primary.latest_sequence(session_id, tenant_id)
            fallback_latest = await self._fallback.latest_sequence(session_id, tenant_id)
            if primary_latest != fallback_latest:
                LOGGER.info(
                    "AgentEvent ES 投影落后，使用 PostgreSQL 事实读取",
                    extra={
                        "session_id": str(session_id),
                        "es_sequence": primary_latest,
                        "postgres_sequence": fallback_latest,
                    },
                )
                return await self._fallback.load_session_events(
                    session_id, tenant_id, after_sequence=after_sequence
                )
            return await self._primary.load_session_events(
                session_id, tenant_id, after_sequence=after_sequence
            )
        except Exception:
            LOGGER.warning("AgentEvent ES 读取失败，回退 PostgreSQL", exc_info=True)
            return await self._fallback.load_session_events(
                session_id, tenant_id, after_sequence=after_sequence
            )

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        try:
            primary = await self._primary.latest_sequence(session_id, tenant_id)
            fallback = await self._fallback.latest_sequence(session_id, tenant_id)
            values = [value for value in (primary, fallback) if value is not None]
            return max(values) if values else None
        except Exception:
            LOGGER.warning("AgentEvent ES sequence 读取失败，回退 PostgreSQL", exc_info=True)
            return await self._fallback.latest_sequence(session_id, tenant_id)

    @staticmethod
    def _merge(primary: list[AgentEvent], fallback: list[AgentEvent]) -> list[AgentEvent]:
        """以 PG 补齐 ES 缺失事件，并优先使用 PG 的完整 payload。"""
        by_sequence = {event.sequence: event for event in primary if event.sequence is not None}
        for event in fallback:
            if event.sequence is not None:
                by_sequence[event.sequence] = event
        return [by_sequence[key] for key in sorted(by_sequence) if key is not None]
