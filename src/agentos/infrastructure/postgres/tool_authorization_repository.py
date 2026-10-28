"""PostgresToolAuthorizationRepository：OS 基座工具授权（os_tool_grants）的仓储实现。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务。
- 授权判定只走 grant_authorized_names.sql 一条语句，保证与会话闸门、运行时闸门
  使用完全相同的口径，避免两处判定逻辑漂移。
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.tool import ToolVisibility
from agentos.domain.tool_authorization import ToolGrant, ToolGrantAction

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_GRANT_LIST = _load_sql("grant_list.sql")
_SQL_GRANT_UPSERT = _load_sql("grant_upsert.sql")
_SQL_GRANT_DELETE = _load_sql("grant_delete.sql")
_SQL_AUTHORIZED_NAMES = _load_sql("grant_authorized_names.sql")
_SQL_VISIBILITY_SET = _load_sql("tool_visibility_set.sql")
_SQL_AUDIT = _load_sql("tool_visibility_audit.sql")


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def _as_json(value: dict[str, Any] | None) -> str | None:
    # asyncpg 不认 dict → jsonb，显式序列化；None 保持 SQL NULL。
    return None if value is None else json.dumps(value, ensure_ascii=False)


def _row_to_grant(row: asyncpg.Record) -> ToolGrant:
    return ToolGrant(
        tenant_id=str(row["tenant_id"]),
        user_id=str(row["user_id"]),
        tool_name=str(row["tool_name"]),
        granted_by=str(row["granted_by"]),
        reason=str(row["reason"]),
        created_at=_as_utc(row["created_at"]),
    )


class PostgresToolAuthorizationRepository:
    """asyncpg 实现的 ToolAuthorizationRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def list_grants(
        self,
        tenant_id: str,
        *,
        user_id: str | None = None,
        tool_name: str | None = None,
    ) -> list[ToolGrant]:
        rows = await self._conn.fetch(_SQL_GRANT_LIST, tenant_id, user_id, tool_name)
        return [_row_to_grant(row) for row in rows]

    async def upsert_grant(
        self,
        tenant_id: str,
        user_id: str,
        tool_name: str,
        *,
        granted_by: str = "",
        reason: str = "",
    ) -> None:
        await self._conn.execute(
            _SQL_GRANT_UPSERT, tenant_id, user_id, tool_name, granted_by, reason
        )

    async def delete_grant(self, tenant_id: str, user_id: str, tool_name: str) -> bool:
        """撤销授权；返回 True 表示确实删掉了一行。"""
        removed = await self._conn.fetchval(_SQL_GRANT_DELETE, tenant_id, user_id, tool_name)
        return bool(removed)

    async def authorized_names(
        self, tenant_id: str, user_id: str, names: list[str]
    ) -> set[str]:
        """按判定公式返回 names 中该用户确实可用的工具名（默认拒绝）。"""
        if not names:
            return set()
        rows = await self._conn.fetch(_SQL_AUTHORIZED_NAMES, tenant_id, user_id, list(names))
        return {str(row["name"]) for row in rows}

    async def set_visibility(
        self, tenant_id: str, name: str, visibility: ToolVisibility
    ) -> int:
        """改写某工具名在租户下的可见范围；返回受影响行数（0 表示不存在）。"""
        affected = await self._conn.fetchval(
            _SQL_VISIBILITY_SET, tenant_id, name, visibility.value
        )
        return int(affected or 0)

    async def record_audit(
        self,
        tenant_id: str,
        tool_name: str,
        action: ToolGrantAction,
        *,
        user_id: str = "",
        old_value: dict[str, Any] | None = None,
        new_value: dict[str, Any] | None = None,
        actor: str = "",
        reason: str = "",
    ) -> None:
        await self._conn.execute(
            _SQL_AUDIT,
            tenant_id,
            tool_name,
            user_id,
            action.value,
            _as_json(old_value),
            _as_json(new_value),
            actor,
            reason,
        )
