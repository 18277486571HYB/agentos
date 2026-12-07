"""PostgresEventChunkRepository：Event Chunk Chain 的 asyncpg 实现。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由调用方在同一事务内完成「先删后插」的整事件替换。
- 链式读取不跨来源事件（SQL 内约束 source_event_id 一致）。
"""

from __future__ import annotations

import uuid
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.event_chunk import EventChunk
from agentos.domain.ports import NavigationWalkDirection

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_DELETE_BY_EVENT = _load_sql("event_chunks_delete_by_event.sql")
_SQL_INSERT = _load_sql("event_chunks_insert.sql")
_SQL_GET = _load_sql("event_chunk_get.sql")
_SQL_LIST_BY_EVENT = _load_sql("event_chunks_list_by_event.sql")
_SQL_WALK_PREV = _load_sql("event_chunk_walk_prev.sql")
_SQL_WALK_NEXT = _load_sql("event_chunk_walk_next.sql")

_WALK_SQL: dict[NavigationWalkDirection, str] = {
    "prev": _SQL_WALK_PREV,
    "next": _SQL_WALK_NEXT,
}


def _row_to_chunk(row: asyncpg.Record) -> EventChunk:
    prev_raw = row["prev_chunk_id"]
    next_raw = row["next_chunk_id"]
    return EventChunk(
        chunk_id=uuid.UUID(str(row["chunk_id"])),
        tenant_id=str(row["tenant_id"]),
        session_id=uuid.UUID(str(row["session_id"])),
        source_event_id=uuid.UUID(str(row["source_event_id"])),
        source_event_sequence=int(row["source_sequence"]),
        chunk_index=int(row["chunk_index"]),
        prev_chunk_id=uuid.UUID(str(prev_raw)) if prev_raw else None,
        next_chunk_id=uuid.UUID(str(next_raw)) if next_raw else None,
        start_offset=int(row["start_offset"]),
        end_offset=int(row["end_offset"]),
        content=str(row["content"]),
        content_hash=str(row["content_hash"]),
        chunker_version=str(row["chunker_version"]),
    )


class PostgresEventChunkRepository:
    """绑定当前事务连接的 Chunk Chain 读写实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def replace_for_event(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        source_event_id: uuid.UUID,
        chunks: list[EventChunk],
    ) -> None:
        await self._conn.execute(_SQL_DELETE_BY_EVENT, tenant_id, source_event_id)
        if not chunks:
            return
        await self._conn.execute(
            _SQL_INSERT,
            tenant_id,
            [chunk.session_id for chunk in chunks],
            [chunk.chunk_id for chunk in chunks],
            [chunk.source_event_id for chunk in chunks],
            [chunk.source_event_sequence for chunk in chunks],
            [chunk.chunk_index for chunk in chunks],
            [chunk.prev_chunk_id for chunk in chunks],
            [chunk.next_chunk_id for chunk in chunks],
            [chunk.start_offset for chunk in chunks],
            [chunk.end_offset for chunk in chunks],
            [chunk.content for chunk in chunks],
            [chunk.content_hash for chunk in chunks],
            chunks[0].chunker_version,
        )

    async def get_chunk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        chunk_id: uuid.UUID,
    ) -> EventChunk | None:
        row = await self._conn.fetchrow(_SQL_GET, tenant_id, session_id, chunk_id)
        return _row_to_chunk(row) if row is not None else None

    async def list_by_event(
        self,
        *,
        tenant_id: str,
        source_event_id: uuid.UUID,
    ) -> list[EventChunk]:
        rows = await self._conn.fetch(_SQL_LIST_BY_EVENT, tenant_id, source_event_id)
        return [_row_to_chunk(row) for row in rows]

    async def walk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        anchor_chunk_id: uuid.UUID,
        direction: NavigationWalkDirection,
        steps: int,
    ) -> list[EventChunk]:
        if steps <= 0:
            return []
        rows = await self._conn.fetch(
            _WALK_SQL[direction],
            tenant_id,
            session_id,
            anchor_chunk_id,
            steps,
        )
        return [_row_to_chunk(row) for row in rows]
