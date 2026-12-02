"""PostgresSessionRepository：基于 asyncpg 实现 SessionRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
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

from agentos.domain.session import Session, SessionStatus, SessionViewerScope

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("session_select.sql")
_SQL_SELECT_FOR_UPDATE = _load_sql("session_select_for_update.sql")
_SQL_INSERT = _load_sql("session_insert.sql")
_SQL_LIST = _load_sql("session_list.sql")
_SQL_VISIBLE = _load_sql("session_visible.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_session(row: asyncpg.Record) -> Session:
    raw_meta: Any = row["metadata"]
    meta: dict[str, Any] = json.loads(raw_meta) if isinstance(raw_meta, str) else (raw_meta or {})
    return Session(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        config=json.loads(row["config"])
        if isinstance(row["config"], str)
        else (row["config"] or {}),
        user_id=str(row["user_id"]),
        title=str(row["title"]),
        status=SessionStatus(row["status"]),
        metadata=meta,
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
    )


class PostgresSessionRepository:
    """asyncpg 实现的 SessionRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        row = await self._conn.fetchrow(_SQL_SELECT, session_id, tenant_id)
        return _row_to_session(row) if row else None

    async def get_for_update(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        """在当前事务中锁定 Session 行后读取。"""
        row = await self._conn.fetchrow(_SQL_SELECT_FOR_UPDATE, session_id, tenant_id)
        return _row_to_session(row) if row else None

    async def save(self, session: Session) -> None:
        """新增或更新 Session（幂等）。"""
        await self._conn.fetchrow(
            _SQL_INSERT,
            session.id,
            session.tenant_id,
            session.user_id,
            session.title,
            session.status.value,
            json.dumps(session.metadata, ensure_ascii=False),
            json.dumps(session.config, ensure_ascii=False),
            session.created_at,
            session.updated_at,
        )

    async def list_visible(
        self,
        tenant_id: str,
        scope: SessionViewerScope,
        *,
        system_code: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        rows = await self._conn.fetch(
            _SQL_LIST,
            tenant_id,
            scope.user_id,
            scope.unrestricted,
            list(scope.dept_ids),
            system_code,
            limit,
            offset,
        )
        return [_row_to_session(r) for r in rows]

    async def is_visible(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        scope: SessionViewerScope,
        *,
        system_code: str,
    ) -> bool:
        visible = await self._conn.fetchval(
            _SQL_VISIBLE,
            session_id,
            tenant_id,
            scope.user_id,
            scope.unrestricted,
            list(scope.dept_ids),
            system_code,
        )
        return bool(visible)
