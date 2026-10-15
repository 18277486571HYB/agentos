"""PostgresTenantRepository：基于 asyncpg 实现 TenantRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 所有写操作通过 asyncpg Connection 执行，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM，仅使用 asyncpg 原生连接。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.tenant import Tenant, TenantStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("tenant_insert.sql")
_SQL_SELECT_BY_ID = _load_sql("tenant_select_by_id.sql")
_SQL_SELECT_BY_SLUG = _load_sql("tenant_select_by_slug.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_tenant(row: asyncpg.Record) -> Tenant:
    return Tenant(
        id=uuid.UUID(str(row["id"])),
        slug=str(row["slug"]),
        name=str(row["name"]),
        status=TenantStatus(row["status"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
        dsn=str(row["dsn"]) if row["dsn"] else None,
    )


class PostgresTenantRepository:
    """asyncpg 实现的 TenantRepository。接受 Connection 而非 Pool，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get_by_id(self, tenant_id: uuid.UUID) -> Tenant | None:
        row = await self._conn.fetchrow(_SQL_SELECT_BY_ID, tenant_id)
        return _row_to_tenant(row) if row else None

    async def get_by_slug(self, slug: str) -> Tenant | None:
        row = await self._conn.fetchrow(_SQL_SELECT_BY_SLUG, slug)
        return _row_to_tenant(row) if row else None

    async def save(self, tenant: Tenant) -> None:
        """新增或更新租户（幂等）。slug 全局唯一，冲突时 DB 层抛出 UniqueViolationError。"""
        await self._conn.fetchrow(
            _SQL_INSERT,
            tenant.id,
            tenant.slug,
            tenant.name,
            tenant.status.value,
            tenant.dsn,
            tenant.created_at,
            tenant.updated_at,
        )
