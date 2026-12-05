"""PostgresToolRepository：基于 asyncpg 实现 ToolRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Collection
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.tool import (
    RiskLevel,
    Tool,
    ToolOrigin,
    ToolSchema,
    ToolStatus,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_GET = _load_sql("tool_get.sql")
_SQL_GET_RAW = _load_sql("tool_get_raw.sql")
_SQL_GET_BY_NAME = _load_sql("tool_get_by_name.sql")
_SQL_GET_ANY_BY_NAME = _load_sql("tool_get_any_by_name.sql")
_SQL_LIST_BY_NAMES = _load_sql("tool_list_by_names.sql")
_SQL_SEARCH = _load_sql("tool_search.sql")
_SQL_LIST = _load_sql("tool_list.sql")
_SQL_COUNT = _load_sql("tool_count.sql")
_SQL_UPSERT = _load_sql("tool_upsert.sql")
_SQL_OVERRIDE_GET = _load_sql("tool_override_get.sql")
_SQL_OVERRIDE_ADD = _load_sql("tool_override_add.sql")
_SQL_OVERRIDE_REMOVE = _load_sql("tool_override_remove.sql")


def _as_dict(raw: object) -> dict[str, Any]:
    """JSONB 列在 asyncpg 下可能已解码为 dict，也可能仍是 str。"""
    if isinstance(raw, str):
        decoded: Any = json.loads(raw)
        return dict(decoded) if isinstance(decoded, dict) else {}
    if isinstance(raw, dict):
        return {str(k): v for k, v in raw.items()}
    return {}


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def _like_pattern(query: str | None) -> str | None:
    """把用户关键字转成 ILIKE 模式：转义通配符后再包裹 %。

    不转义的话，用户输入 ``_`` 会匹配任意单字符、``%`` 会匹配任意串，
    搜索结果与字面语义不符；反斜杠本身也必须先转义（SQL 里用 ESCAPE '\\'）。
    """
    if query is None:
        return None
    keyword = query.strip()
    if not keyword:
        return None
    escaped = keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _row_to_tool(row: asyncpg.Record) -> Tool:
    schema = ToolSchema(
        input_schema=_as_dict(row["input_schema"]),
        output_schema=_as_dict(row["output_schema"]),
        version=str(row["schema_version"]),
    )
    return Tool(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        name=str(row["name"]),
        display_name=str(row["display_name"]),
        description=str(row["description"]),
        version=str(row["version"]),
        status=ToolStatus(str(row["status"])),
        risk_level=RiskLevel(str(row["risk_level"])),
        schema=schema,
        runtime_endpoint=str(row["runtime_endpoint"]),
        metadata=_as_dict(row["metadata"]),
        created_at=_as_utc(row["created_at"]),
        updated_at=_as_utc(row["updated_at"]),
        origin=ToolOrigin(str(row["origin"])),
        execution_policy=str(row.get("execution_policy") or "inline"),
        execution_mode=str(row.get("execution_mode") or "async"),
        timeout_seconds=row.get("timeout_seconds"),
    )


class PostgresToolRepository:
    """asyncpg 实现的 ToolRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET, str(tool_id), tenant_id)
        return _row_to_tool(row) if row else None

    async def get_raw(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET_RAW, str(tool_id), tenant_id)
        return _row_to_tool(row) if row else None

    async def is_overridden(self, tool_id: uuid.UUID, tenant_id: str) -> bool:
        row = await self._conn.fetchrow(_SQL_OVERRIDE_GET, tenant_id, str(tool_id))
        return row is not None

    async def add_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        await self._conn.execute(_SQL_OVERRIDE_ADD, tenant_id, str(tool_id))

    async def remove_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        await self._conn.execute(_SQL_OVERRIDE_REMOVE, tenant_id, str(tool_id))

    async def get_by_name(self, name: str, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_NAME, name, tenant_id)
        return _row_to_tool(row) if row else None

    async def get_any_by_name(self, name: str, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET_ANY_BY_NAME, name, tenant_id)
        return _row_to_tool(row) if row else None

    async def save(self, tool: Tool) -> None:
        await self._conn.execute(
            _SQL_UPSERT,
            tool.id,
            tool.tenant_id,
            tool.name,
            tool.display_name,
            tool.description,
            tool.version,
            tool.status.value,
            tool.risk_level.value,
            json.dumps(tool.schema.input_schema, ensure_ascii=False),
            json.dumps(tool.schema.output_schema, ensure_ascii=False),
            tool.schema.version,
            tool.runtime_endpoint,
            json.dumps(tool.metadata, ensure_ascii=False),
            tool.created_at,
            tool.updated_at,
            tool.origin.value,
        )

    async def list_by_names(self, names: list[str], tenant_id: str) -> list[Tool]:
        rows = await self._conn.fetch(_SQL_LIST_BY_NAMES, names, tenant_id)
        return [_row_to_tool(r) for r in rows]

    async def search(
        self,
        tenant_id: str,
        *,
        names: Collection[str],
        exclude: Collection[str],
        query: str,
        limit: int,
    ) -> list[Tool]:
        rows = await self._conn.fetch(
            _SQL_SEARCH,
            tenant_id,
            list(names),
            list(exclude),
            query,
            _like_pattern(query),
            limit,
        )
        return [_row_to_tool(r) for r in rows]

    async def list(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Tool]:
        rows = await self._conn.fetch(
            _SQL_LIST,
            tenant_id,
            origin.value if origin is not None else None,
            status.value if status is not None else None,
            _like_pattern(query),
            plugin,
            limit,
            offset,
        )
        return [_row_to_tool(r) for r in rows]

    async def count(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
    ) -> int:
        total = await self._conn.fetchval(
            _SQL_COUNT,
            tenant_id,
            origin.value if origin is not None else None,
            status.value if status is not None else None,
            _like_pattern(query),
            plugin,
        )
        return int(total or 0)
