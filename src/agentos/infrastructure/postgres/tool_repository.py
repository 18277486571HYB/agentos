"""PostgresToolRepository：基于 asyncpg 实现 ToolRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.tool import RiskLevel, Tool, ToolSchema, ToolStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_GET = _load_sql("tool_get.sql")
_SQL_GET_BY_NAME = _load_sql("tool_get_by_name.sql")
_SQL_LIST_BY_NAMES = _load_sql("tool_list_by_names.sql")
_SQL_UPSERT = _load_sql("tool_upsert.sql")


def _row_to_tool(row: asyncpg.Record) -> Tool:
    input_schema = json.loads(row["input_schema"]) if isinstance(row["input_schema"], str) else dict(row["input_schema"])
    output_schema = json.loads(row["output_schema"]) if isinstance(row["output_schema"], str) else dict(row["output_schema"])
    metadata = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else dict(row["metadata"])
    schema = ToolSchema(
        input_schema=input_schema,
        output_schema=output_schema,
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
        metadata=metadata,
        created_at=row["created_at"].replace(tzinfo=UTC) if row["created_at"].tzinfo is None else row["created_at"],
        updated_at=row["updated_at"].replace(tzinfo=UTC) if row["updated_at"].tzinfo is None else row["updated_at"],
    )


class PostgresToolRepository:
    """asyncpg 实现的 ToolRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET, str(tool_id), tenant_id)
        return _row_to_tool(row) if row else None

    async def get_by_name(self, name: str, tenant_id: str) -> Tool | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_NAME, name, tenant_id)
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
        )

    async def list_by_names(self, names: list[str], tenant_id: str) -> list[Tool]:
        rows = await self._conn.fetch(_SQL_LIST_BY_NAMES, names, tenant_id)
        return [_row_to_tool(r) for r in rows]
