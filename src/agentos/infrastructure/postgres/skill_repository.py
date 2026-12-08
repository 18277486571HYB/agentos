"""PostgresSkillRepository：基于 asyncpg 实现 SkillRepository Port。

规则与既有仓储一致：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 代码中硬编码 SQL。
- 所有查询限定本租户 + 平台 ``__platform__``，与 RLS 策略同口径。
- 接受 conn（UnitOfWork 事务内使用）。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.skill import Skill, SkillResource, SkillResourceMeta, SkillStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_GET = _load("skill_get.sql")
_SQL_GET_BY_NAME_VER = _load("skill_get_by_name_version.sql")
_SQL_LIST = _load("skill_list.sql")
_SQL_UPSERT = _load("skill_upsert.sql")
_SQL_RESOURCE_GET = _load("skill_resource_get.sql")
_SQL_RESOURCE_LIST = _load("skill_resource_list.sql")
_SQL_RESOURCE_LIST_META = _load("skill_resource_list_meta.sql")
_SQL_RESOURCE_SEARCH = _load("skill_resource_search.sql")
_SQL_RESOURCE_UPSERT = _load("skill_resource_upsert.sql")
_SQL_RESOURCE_DELETE = _load("skill_resource_delete_by_skill.sql")


def _metadata(row: asyncpg.Record) -> dict[str, Any]:
    raw = row.get("metadata")
    if isinstance(raw, str):
        return dict(json.loads(raw))
    return dict(raw or {})


def _aware(value: Any) -> Any:
    if hasattr(value, "tzinfo") and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _row_to_skill(row: asyncpg.Record) -> Skill:
    return Skill(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        name=str(row["name"]),
        display_name=str(row["display_name"]),
        description=str(row["description"]),
        instructions=str(row["instructions"]),
        tool_names=tuple(str(n) for n in (row["tool_names"] or [])),
        version=str(row["version"]),
        status=SkillStatus(str(row["status"])),
        content_hash=str(row.get("content_hash") or ""),
        source=str(row.get("source") or "upload"),
        metadata=_metadata(row),
        created_by=row.get("created_by"),
        created_at=_aware(row["created_at"]),
        updated_at=_aware(row["updated_at"]),
    )


def _row_to_resource(row: asyncpg.Record) -> SkillResource:
    return SkillResource(
        id=uuid.UUID(str(row["id"])),
        skill_id=uuid.UUID(str(row["skill_id"])),
        tenant_id=str(row["tenant_id"]),
        path=str(row["path"]),
        content=str(row["content"]),
        content_hash=str(row["content_hash"]),
        created_at=_aware(row["created_at"]),
    )


class PostgresSkillRepository:
    """Skill 与 SkillResource 的 Postgres 实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, skill_id: uuid.UUID, tenant_id: str) -> Skill | None:
        row = await self._conn.fetchrow(_SQL_GET, str(skill_id), tenant_id)
        return _row_to_skill(row) if row else None

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> Skill | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_NAME_VER, name, version, tenant_id)
        return _row_to_skill(row) if row else None

    async def save(self, skill: Skill) -> None:
        await self._conn.execute(
            _SQL_UPSERT,
            str(skill.id),
            skill.tenant_id,
            skill.name,
            skill.display_name,
            skill.description,
            skill.instructions,
            list(skill.tool_names),
            skill.version,
            skill.status.value,
            skill.content_hash,
            skill.source,
            json.dumps(skill.metadata, ensure_ascii=False),
            skill.created_by,
            skill.created_at,
            skill.updated_at,
        )

    async def list_by_tenant(
        self,
        tenant_id: str,
        *,
        status: SkillStatus | None = None,
        names: list[str] | None = None,
    ) -> list[Skill]:
        rows = await self._conn.fetch(
            _SQL_LIST,
            tenant_id,
            status.value if status else None,
            list(names) if names else None,
        )
        return [_row_to_skill(r) for r in rows]

    async def get_resource(
        self,
        *,
        skill_id: uuid.UUID,
        path: str,
        tenant_id: str,
    ) -> SkillResource | None:
        row = await self._conn.fetchrow(_SQL_RESOURCE_GET, str(skill_id), path, tenant_id)
        return _row_to_resource(row) if row else None

    async def list_resources(self, *, skill_id: uuid.UUID, tenant_id: str) -> list[SkillResource]:
        rows = await self._conn.fetch(_SQL_RESOURCE_LIST, str(skill_id), tenant_id)
        return [_row_to_resource(r) for r in rows]

    async def list_resource_meta(
        self, *, skill_id: uuid.UUID, tenant_id: str
    ) -> list[SkillResourceMeta]:
        rows = await self._conn.fetch(_SQL_RESOURCE_LIST_META, str(skill_id), tenant_id)
        return [
            SkillResourceMeta(
                path=str(r["path"]),
                char_count=int(r["char_count"] or 0),
                line_count=int(r["line_count"] or 0),
                content_hash=str(r["content_hash"]),
            )
            for r in rows
        ]

    async def search_resources(
        self,
        *,
        skill_id: uuid.UUID,
        tenant_id: str,
        keyword: str,
        path_prefix: str | None = None,
        limit: int = 20,
    ) -> list[SkillResource]:
        rows = await self._conn.fetch(
            _SQL_RESOURCE_SEARCH,
            str(skill_id),
            tenant_id,
            keyword,
            path_prefix,
            limit,
        )
        return [_row_to_resource(r) for r in rows]

    async def save_resource(self, resource: SkillResource) -> None:
        await self._conn.execute(
            _SQL_RESOURCE_UPSERT,
            str(resource.id),
            str(resource.skill_id),
            resource.tenant_id,
            resource.path,
            resource.content,
            resource.content_hash,
            resource.created_at,
        )

    async def delete_resources(self, *, skill_id: uuid.UUID, tenant_id: str) -> None:
        await self._conn.execute(_SQL_RESOURCE_DELETE, str(skill_id), tenant_id)
