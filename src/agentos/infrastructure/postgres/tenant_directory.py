"""租户数据库目录:租户 → 库 DSN 的解析(带进程内缓存)。

解析优先级:
1. 控制库 tenants 表的 dsn 列(显式指定,大客户专属库)
2. 环境变量模板 AGENTOS_TENANT_DATABASE_URL_TEMPLATE({tenant_id} 占位)
3. 都没有 → 单库兼容模式(返回 None,调用方回落主池)

缓存 60 秒;refresh() 供测试与新租户注册后主动失效。
"""

from __future__ import annotations

import logging
import re
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

LOGGER = logging.getLogger(__name__)

_CACHE_TTL_SECONDS = 60.0
# 租户标识符消毒:字母数字加连字符下划线,长度限 64。
_TENANT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


class TenantDirectoryError(RuntimeError):
    """租户目录查询失败或配置非法。"""


def sanitize_tenant_id(tenant_id: str) -> str:
    """校验租户标识符(用于模板内插);非法即抛错,绝不放行进 DSN。"""
    if not _TENANT_ID_RE.match(tenant_id):
        raise TenantDirectoryError(f"租户标识符非法：{tenant_id!r}")
    return tenant_id


class TenantDatabaseDirectory:
    """从控制库读租户 → DSN 映射,带 TTL 缓存。"""

    def __init__(
        self,
        *,
        control_pool: asyncpg.Pool,
        template: str = "",
        cache_ttl_seconds: float = _CACHE_TTL_SECONDS,
    ) -> None:
        self._control_pool = control_pool
        self._template = template
        self._ttl = cache_ttl_seconds
        self._cache: dict[str, str | None] = {}
        self._cached_at: dict[str, float] = {}

    @property
    def multi_db_enabled(self) -> bool:
        """模板与注册表至少其一可用才启用多库;否则单库兼容。"""
        return bool(self._template)

    def resolve(self, tenant_id: str) -> str | None:
        """同步解析(缓存命中);未命中返回 None,由 ensure 解析后填充。

        设计取舍:resolve 永不抛错、永不等 IO——路径上调用方拿到 None 时
        调 ensure() 异步预热;这避免每个事务都付一次目录查询。
        """
        now = time.monotonic()
        cached_at = self._cached_at.get(tenant_id)
        if cached_at is not None and now - cached_at < self._ttl:
            return self._cache.get(tenant_id)
        return None

    async def ensure(self, tenant_id: str) -> str | None:
        """异步解析并填充缓存;返回租户库 DSN,单库模式返回 None。"""
        now = time.monotonic()
        cached_at = self._cached_at.get(tenant_id)
        if cached_at is not None and now - cached_at < self._ttl:
            return self._cache.get(tenant_id)
        dsn = await self._lookup(tenant_id)
        self._cache[tenant_id] = dsn
        self._cached_at[tenant_id] = now
        return dsn

    async def _lookup(self, tenant_id: str) -> str | None:
        if not self._template:
            # 单库兼容模式:不查控制库(本地无 tenants 行时保持原行为)。
            return None
        row = None
        try:
            # 业务侧 tenant_id 是自由字符串(常见为 slug,如 chatmov-primary),
            # 也允许用 UUID 主键寻址:两者都匹配。
            row = await self._control_pool.fetchrow(
                "SELECT dsn FROM tenants WHERE slug = $1 OR id::text = $1", tenant_id
            )
        except Exception:
            LOGGER.warning("租户目录查询失败，回落模板", extra={"tenant_id": tenant_id})
        if row is not None and row["dsn"]:
            return str(row["dsn"])
        return self._template.format(tenant_id=sanitize_tenant_id(tenant_id))

    def invalidate(self, tenant_id: str | None = None) -> None:
        """失效缓存;tenant_id 为 None 时清空全部。"""
        if tenant_id is None:
            self._cache.clear()
            self._cached_at.clear()
        else:
            self._cache.pop(tenant_id, None)
            self._cached_at.pop(tenant_id, None)

    async def list_tenant_databases(self) -> list[tuple[str, str | None]]:
        """枚举全部租户库(控制面扇出用):返回 (tenant_id, dsn) 列表。

        单库模式返回空列表(调用方按主池单元素处理)。
        """
        if not self._template:
            return []
        try:
            rows = await self._control_pool.fetch(
                "SELECT slug AS tenant_key, dsn FROM tenants ORDER BY slug"
            )
        except Exception:
            LOGGER.exception("枚举租户库失败")
            return []
        result: list[tuple[str, str | None]] = []
        for row in rows:
            tenant_id = str(row["tenant_key"])
            if tenant_id == "__platform__":
                # 平台内置数据不是可路由租户:其行在每个租户库各有一份,
                # 按模板合成会指向不存在的库。扇出已由主池代表。
                continue
            dsn = row["dsn"] and str(row["dsn"])
            if not dsn:
                try:
                    dsn = self._template.format(tenant_id=sanitize_tenant_id(tenant_id))
                except TenantDirectoryError:
                    LOGGER.warning("租户标识符非法，跳过", extra={"tenant_id": tenant_id})
                    continue
            result.append((tenant_id, dsn))
        return result
