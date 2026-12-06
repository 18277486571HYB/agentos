"""PostgresEventNavigationRepository：Event Chain 导航投影的 asyncpg 实现。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，与 EventStore 共享同一 UoW 事务。
- 不修改 agent_events（append-only 事实源），只维护独立导航表。
"""

from __future__ import annotations

import uuid
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.event_chain import EventNavigationNode
from agentos.domain.ports import NavigationWalkDirection

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_APPEND = _load_sql("event_navigation_append.sql")
_SQL_GET = _load_sql("event_navigation_get.sql")
_SQL_WALK_PREV = _load_sql("event_navigation_walk_prev.sql")
_SQL_WALK_NEXT = _load_sql("event_navigation_walk_next.sql")

_WALK_SQL: dict[NavigationWalkDirection, str] = {
    "prev": _SQL_WALK_PREV,
    "next": _SQL_WALK_NEXT,
}


def _row_to_node(row: asyncpg.Record) -> EventNavigationNode:
    prev_raw = row["prev_event_id"]
    next_raw = row["next_event_id"]
    return EventNavigationNode(
        tenant_id=str(row["tenant_id"]),
        session_id=uuid.UUID(str(row["session_id"])),
        event_id=uuid.UUID(str(row["event_id"])),
        sequence=int(row["sequence"]),
        prev_event_id=uuid.UUID(str(prev_raw)) if prev_raw else None,
        next_event_id=uuid.UUID(str(next_raw)) if next_raw else None,
    )


class PostgresEventNavigationRepository:
    """绑定当前事务连接的 Event Chain 导航读写实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def append_node(self, node: EventNavigationNode) -> None:
        await self._conn.execute(
            _SQL_APPEND,
            node.tenant_id,
            node.session_id,
            node.sequence,
            node.event_id,
        )

    async def get_node(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        event_id: uuid.UUID,
    ) -> EventNavigationNode | None:
        row = await self._conn.fetchrow(_SQL_GET, tenant_id, session_id, event_id)
        return _row_to_node(row) if row is not None else None

    async def walk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        anchor_event_id: uuid.UUID,
        direction: NavigationWalkDirection,
        steps: int,
    ) -> list[EventNavigationNode]:
        if steps <= 0:
            return []
        rows = await self._conn.fetch(
            _WALK_SQL[direction],
            tenant_id,
            session_id,
            anchor_event_id,
            steps,
        )
        return [_row_to_node(r) for r in rows]
