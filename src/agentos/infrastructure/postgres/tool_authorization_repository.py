"""PostgresToolAuthorizationRepository：工具侧授权范围的仓储实现。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 管理事务。
- 授权判定只走 grant_authorized_names.sql 一条语句，保证与会话闸门、运行时闸门
  使用完全相同的口径，避免两处判定逻辑漂移。
- 这里只维护「工具一侧」的范围配置；用户拥有哪些权限码来自 chat-auth 的授权副本。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.tool_authorization import ToolGrantAction

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_AUTHORIZED_NAMES = _load_sql("grant_authorized_names.sql")
_SQL_DEPT_SCOPE_LIST = _load_sql("tool_dept_scope_list.sql")
_SQL_DEPT_SCOPE_DELETE = _load_sql("tool_dept_scope_delete.sql")
_SQL_DEPT_SCOPE_INSERT = _load_sql("tool_dept_scope_insert.sql")
_SQL_ROLE_SCOPE_LIST = _load_sql("tool_role_scope_list.sql")
_SQL_ROLE_SCOPE_DELETE = _load_sql("tool_role_scope_delete.sql")
_SQL_ROLE_SCOPE_INSERT = _load_sql("tool_role_scope_insert.sql")
_SQL_AUDIT = _load_sql("tool_visibility_audit.sql")


def _as_json(value: dict[str, Any] | None) -> str | None:
    # asyncpg 不认 dict → jsonb，显式序列化；None 保持 SQL NULL。
    return None if value is None else json.dumps(value, ensure_ascii=False)


class PostgresToolAuthorizationRepository:
    """asyncpg 实现的 ToolAuthorizationRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def authorized_names(
        self, tenant_id: str, user_id: str, names: list[str], *, system_code: str
    ) -> set[str]:
        """按判定公式返回 names 中该用户确实可用的工具名（默认拒绝）。"""
        if not names:
            return set()
        rows = await self._conn.fetch(
            _SQL_AUTHORIZED_NAMES, tenant_id, user_id, list(names), system_code
        )
        return {str(row["name"]) for row in rows}

    async def list_dept_scope(self, tenant_id: str, name: str) -> list[str]:
        """返回某工具限定的部门集合；空列表表示不限定部门。"""
        rows = await self._conn.fetch(_SQL_DEPT_SCOPE_LIST, tenant_id, name)
        return [str(row["dept_id"]) for row in rows]

    async def replace_dept_scope(self, tenant_id: str, name: str, dept_ids: list[str]) -> None:
        """整体替换某工具的部门范围；传空列表表示取消限定。"""
        await self._conn.execute(_SQL_DEPT_SCOPE_DELETE, tenant_id, name)
        await self._conn.execute(_SQL_DEPT_SCOPE_INSERT, tenant_id, name, list(dept_ids))

    async def list_role_scope(self, tenant_id: str, name: str) -> list[str]:
        """返回某工具限定的角色编码；空列表表示不限定角色。"""
        rows = await self._conn.fetch(_SQL_ROLE_SCOPE_LIST, tenant_id, name)
        return [str(row["role_code"]) for row in rows]

    async def replace_role_scope(self, tenant_id: str, name: str, role_codes: list[str]) -> None:
        """整体替换某工具的角色范围；传空列表表示取消限定。"""
        await self._conn.execute(_SQL_ROLE_SCOPE_DELETE, tenant_id, name)
        await self._conn.execute(_SQL_ROLE_SCOPE_INSERT, tenant_id, name, list(role_codes))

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
