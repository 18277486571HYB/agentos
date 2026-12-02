"""PostgresPluginRepository：基于 asyncpg 实现 PluginRepository Port。"""

from __future__ import annotations

import json
import uuid
from datetime import UTC
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_GET = _load("plugin_get.sql")
_SQL_GET_BY_NAME_VER = _load("plugin_get_by_name_version.sql")
_SQL_LIST = _load("plugin_list.sql")
_SQL_UPSERT = _load("plugin_upsert.sql")


def _tool_definitions(row: asyncpg.Record) -> list[dict[str, Any]]:
    """读取 tool_definitions 列；历史行（迁移前）没有该列值时返回空列表。"""
    raw = row.get("tool_definitions") if "tool_definitions" in row.keys() else None
    if raw is None:
        return []
    loaded = json.loads(raw) if isinstance(raw, str) else raw
    return [item for item in loaded if isinstance(item, dict)]


def _row_to_plugin(row: asyncpg.Record) -> Plugin:
    manifest = PluginManifest(
        name=str(row["manifest_name"]),
        display_name=str(row["display_name"]),
        version=str(row["version"]),
        description=str(row["description"]),
        tools=list(row["tools"] or []),
        required_permissions=list(row["required_permissions"] or []),
        entry_endpoint=str(row["entry_endpoint"]),
        manifest_hash=str(row["manifest_hash"]),
        tool_definitions=tuple(_tool_definitions(row)),
    )
    metadata = (
        json.loads(row["metadata"])
        if isinstance(row["metadata"], str)
        else dict(row["metadata"] or {})
    )
    created_at = row["created_at"]
    updated_at = row["updated_at"]
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=UTC)
    return Plugin(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        manifest=manifest,
        status=PluginStatus(str(row["status"])),
        signed_by=row["signed_by"],
        metadata=metadata,
        created_at=created_at,
        updated_at=updated_at,
    )


class PostgresPluginRepository:
    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, plugin_id: uuid.UUID, tenant_id: str) -> Plugin | None:
        row = await self._conn.fetchrow(_SQL_GET, str(plugin_id), tenant_id)
        return _row_to_plugin(row) if row else None

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> Plugin | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_NAME_VER, name, version, tenant_id)
        return _row_to_plugin(row) if row else None

    async def save(self, plugin: Plugin) -> None:
        await self._conn.execute(
            _SQL_UPSERT,
            plugin.id,
            plugin.tenant_id,
            plugin.manifest.name,
            plugin.manifest.display_name,
            plugin.manifest.version,
            plugin.manifest.description,
            list(plugin.manifest.tools),
            list(plugin.manifest.required_permissions),
            plugin.manifest.entry_endpoint,
            plugin.manifest.manifest_hash,
            plugin.status.value,
            plugin.signed_by,
            json.dumps(plugin.metadata, ensure_ascii=False),
            plugin.created_at,
            plugin.updated_at,
            json.dumps(list(plugin.manifest.tool_definitions), ensure_ascii=False),
        )

    async def list_by_tenant(
        self,
        tenant_id: str,
        *,
        status: PluginStatus | None = None,
    ) -> list[Plugin]:
        rows = await self._conn.fetch(_SQL_LIST, tenant_id, status.value if status else None)
        return [_row_to_plugin(r) for r in rows]
