"""PostgresMemoryRepository：基于 asyncpg 实现跨会话长期记忆仓储。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中拼接 SQL。
- 依赖当前 UnitOfWork 事务连接与 RLS 变量 app.tenant_id。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.memory import (
    LongTermMemory,
    MemoryCategory,
    MemoryScope,
    MemoryStatus,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_UPSERT = _load_sql("memory_upsert.sql")
_SQL_GET = _load_sql("memory_get.sql")
_SQL_SEARCH = _load_sql("memory_search.sql")
_SQL_TOUCH = _load_sql("memory_touch.sql")
_SQL_SOFT_DELETE = _load_sql("memory_soft_delete.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_memory(row: asyncpg.Record) -> LongTermMemory:
    session_raw = row["source_session_id"]
    tags_raw = row["tags"] or []
    return LongTermMemory(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        scope=MemoryScope(str(row["scope"])),
        user_id=str(row["user_id"]),
        category=MemoryCategory(str(row["category"])),
        memory_key=str(row["memory_key"]) if row["memory_key"] is not None else None,
        content=str(row["content"]),
        tags=tuple(str(tag) for tag in tags_raw),
        importance=int(row["importance"]),
        source_session_id=uuid.UUID(str(session_raw)) if session_raw else None,
        status=MemoryStatus(str(row["status"])),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
        last_accessed_at=_utc(row["last_accessed_at"]),
    )


class PostgresMemoryRepository:
    """绑定当前 asyncpg 事务连接的长期记忆仓储实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def upsert(self, memory: LongTermMemory) -> LongTermMemory:
        """写入新记忆或在相同 memory_key 活跃条目上幂等覆盖。"""
        row = await self._conn.fetchrow(
            _SQL_UPSERT,
            memory.id,
            memory.tenant_id,
            memory.scope.value,
            memory.user_id,
            memory.category.value,
            memory.memory_key,
            memory.content,
            list(memory.tags),
            memory.importance,
            memory.source_session_id,
            memory.status.value,
            memory.created_at,
            memory.updated_at,
        )
        assert row is not None
        return _row_to_memory(row)

    async def get(self, memory_id: uuid.UUID, tenant_id: str) -> LongTermMemory | None:
        """按 ID 和租户加载活跃记忆；不存在或已删除返回 None。"""
        row = await self._conn.fetchrow(_SQL_GET, memory_id, tenant_id)
        return _row_to_memory(row) if row is not None else None

    async def search(
        self,
        tenant_id: str,
        *,
        user_id: str | None = None,
        scope: MemoryScope | None = None,
        category: MemoryCategory | None = None,
        query: str = "",
        limit: int = 20,
        offset: int = 0,
    ) -> list[LongTermMemory]:
        """按作用域、分类与关键词检索活跃记忆。"""
        clean_user = user_id.strip() if isinstance(user_id, str) and user_id.strip() else None
        clean_query = query.strip() if query else None
        rows = await self._conn.fetch(
            _SQL_SEARCH,
            tenant_id,
            clean_user,
            scope.value if scope is not None else None,
            category.value if category is not None else None,
            clean_query,
            max(1, min(int(limit), 100)),
            max(0, int(offset)),
        )
        return [_row_to_memory(row) for row in rows]

    async def touch(
        self,
        tenant_id: str,
        memory_ids: list[uuid.UUID],
        accessed_at: datetime,
    ) -> None:
        """批量更新命中记忆的最后访问时间。"""
        if not memory_ids:
            return
        await self._conn.execute(_SQL_TOUCH, tenant_id, memory_ids, accessed_at)

    async def soft_delete(
        self,
        tenant_id: str,
        *,
        memory_id: uuid.UUID | None = None,
        scope: MemoryScope | None = None,
        user_id: str | None = None,
        memory_key: str | None = None,
        updated_at: datetime,
    ) -> bool:
        """按条件软删除活跃记忆；至少删除一条返回 True。"""
        if memory_id is None and not (memory_key and memory_key.strip()):
            return False
        rows = await self._conn.fetch(
            _SQL_SOFT_DELETE,
            tenant_id,
            memory_id,
            scope.value if scope is not None else None,
            user_id,
            memory_key.strip() if isinstance(memory_key, str) and memory_key.strip() else None,
            updated_at,
        )
        return bool(rows)
