"""PostgresAgentEventStore：基于 asyncpg 实现 EventStore Port（append-only 事件流）。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- sequence 在同一事务内先锁定所属 Session 行，再计算并插入，保证同一 Session 的追加串行。
- UNIQUE(session_id, sequence) 约束作为最后防线；约束冲突意味着并发写入未经过统一锁。
- expected_sequence 校验在 Python 侧完成：先查最大序号，不匹配时抛出 OptimisticLockError。
- 装配 navigation 时，同事务维护 Event Chain 导航投影（派生事件按策略不进链）。
- 接受 Connection，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.errors import OptimisticLockError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.event_chain import EventChainPolicy, EventNavigationNode
from agentos.domain.ports import EventNavigationRepository

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("event_insert.sql")
_SQL_LIST = _load_sql("event_list.sql")
_SQL_LIST_ACTIVE = _load_sql("event_list_from_last_compaction.sql")
_SQL_MAX_SEQUENCE = _load_sql("event_max_sequence.sql")
_SQL_LATEST_SEQUENCE = _load_sql("event_latest_sequence.sql")
_SQL_LOCK_SESSION = _load_sql("session_lock.sql")
_SQL_SELECT_BY_ID = _load_sql("event_select_by_id.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_event(row: asyncpg.Record) -> AgentEvent:
    raw_payload: Any = row["payload"]
    payload: dict[str, Any] = (
        json.loads(raw_payload) if isinstance(raw_payload, str) else (raw_payload or {})
    )
    task_id_raw = row["task_id"]
    return AgentEvent(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        session_id=uuid.UUID(str(row["session_id"])),
        task_id=uuid.UUID(str(task_id_raw)) if task_id_raw else None,
        event_type=EventType(row["event_type"]),
        payload=payload,
        schema_version=int(row["schema_version"]),
        sequence=int(row["sequence"]),
        step_index=row["step_index"],
        correlation_id=row["correlation_id"],
        occurred_at=_utc(row["occurred_at"]) or datetime.now(UTC),
    )


class PostgresAgentEventStore:
    """绑定当前 asyncpg 事务连接的 AgentEventStore 实现。

    sequence 由此类在事务内计算：先锁定所属 Session 行，再 SELECT MAX(sequence)，最后 INSERT。
    调用方必须在 UnitOfWork 事务内调用 append()，否则锁和 SELECT + INSERT 不在同一事务，
    无法保证 sequence 单调性。
    """

    def __init__(
        self,
        conn: asyncpg.Connection,
        *,
        navigation: EventNavigationRepository | None = None,
    ) -> None:
        self._conn = conn
        # 导航投影与事件追加同事务；为 None 时只写事实源（兼容测试与只读装配）。
        self._navigation = navigation

    async def append(
        self,
        event: AgentEvent,
        *,
        expected_sequence: int | None = None,
    ) -> AgentEvent:
        """追加事件到 session 事件流。

        在同一事务内计算下一 sequence；若提供 expected_sequence，
        则校验当前最大序号，不匹配时抛出 OptimisticLockError。
        返回携带 sequence 的新不可变副本。
        """
        row_lock = await self._conn.fetchrow(
            _SQL_LOCK_SESSION,
            event.session_id,
            event.tenant_id,
        )
        if row_lock is None:
            raise OptimisticLockError("Session", str(event.session_id))

        row_seq = await self._conn.fetchrow(_SQL_MAX_SEQUENCE, event.session_id)
        current_max: int = int(row_seq["max_seq"]) if row_seq else 0

        if expected_sequence is not None and current_max != expected_sequence:
            raise OptimisticLockError("AgentEvent", str(event.session_id))

        next_sequence = current_max + 1
        row = await self._conn.fetchrow(
            _SQL_INSERT,
            event.id,
            event.tenant_id,
            event.session_id,
            event.task_id,
            event.event_type.value,
            json.dumps(event.payload, ensure_ascii=False),
            event.schema_version,
            next_sequence,
            event.step_index,
            event.correlation_id,
            event.occurred_at,
        )
        persisted = _row_to_event(row)
        if self._navigation is not None and EventChainPolicy.in_chain(persisted.event_type):
            await self._navigation.append_node(
                EventNavigationNode(
                    tenant_id=persisted.tenant_id,
                    session_id=persisted.session_id,
                    event_id=persisted.id,
                    sequence=next_sequence,
                    prev_event_id=None,
                    next_event_id=None,
                )
            )
        return persisted

    async def get_by_id(self, event_id: uuid.UUID, tenant_id: str) -> AgentEvent | None:
        """按事件 ID 和租户加载单条事件。"""
        row = await self._conn.fetchrow(_SQL_SELECT_BY_ID, event_id, tenant_id)
        return _row_to_event(row) if row is not None else None

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        """加载 Session 事件流，可从指定 sequence 后分页加载。"""
        rows = await self._conn.fetch(_SQL_LIST, session_id, tenant_id, after_sequence)
        return [_row_to_event(r) for r in rows]

    async def load_active_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> list[AgentEvent]:
        """按最新上下文压缩点仅加载活跃事件流，避免长会话全量读取已覆盖原文。"""
        rows = await self._conn.fetch(_SQL_LIST_ACTIVE, session_id, tenant_id)
        return [_row_to_event(r) for r in rows]

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        row = await self._conn.fetchrow(_SQL_LATEST_SEQUENCE, session_id, tenant_id)
        value = row["max_sequence"] if row is not None else None
        return int(value) if value is not None else None
