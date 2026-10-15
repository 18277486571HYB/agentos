"""租户连接池管理器:DSN → 池实例的 LRU 缓存 + 空闲回收。

规则:
- pool_for(tenant_id) 优先命中缓存;未命中经 Directory 解析 DSN 建池。
- DSN 为 None(单库兼容)时返回主池,不建新池。
- 池数超上限时回收最久未用的空闲池;aclose_all 供进程关闭。
- 同步路径(已在事务临界区内)拿不到异步解析结果时回落主池并在后台
  预热——多库模式首个请求前的目录查询由调用方 ensure 完成(见组装层)。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import OrderedDict
from typing import TYPE_CHECKING

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.tenant_directory import TenantDatabaseDirectory

if TYPE_CHECKING:
    pass

LOGGER = logging.getLogger(__name__)

# 平台内置数据(插件/工具/技能)的租户标识。它不是一个可路由的业务租户:
# 分库后这些行在**每个**租户库中各有一份(RLS 策略让它们对所有租户可读),
# 因此按模板合成为 agentos___platform__ 必然指向不存在的库。路由必须把
# 平台作用域映射回主池——主池就是控制库,而 bootstrap 正是经控制库写入的。
_PLATFORM_TENANT_ID = "__platform__"


class TenantPoolManager:
    """租户级连接池的缓存与生命周期管理。"""

    def __init__(
        self,
        *,
        main_pool: asyncpg.Pool,
        directory: TenantDatabaseDirectory,
        cache_size: int = 64,
        idle_seconds: float = 600.0,
        pool_min_size: int = 1,
        pool_max_size: int = 4,
    ) -> None:
        if cache_size <= 0:
            raise ValueError("cache_size 必须大于 0")
        self._main_pool = main_pool
        self._directory = directory
        self._cache_size = cache_size
        self._idle_seconds = idle_seconds
        self._pool_min = pool_min_size
        self._pool_max = max(pool_max_size, pool_min_size)
        self._pools: OrderedDict[str, asyncpg.Pool] = OrderedDict()
        self._last_used: dict[str, float] = {}
        self._lock = asyncio.Lock()
        self._closed = False

    @property
    def multi_db_enabled(self) -> bool:
        return self._directory.multi_db_enabled

    async def pool_for(self, tenant_id: str) -> asyncpg.Pool:
        """取租户池;解析不到 DSN(单库模式/目录未命中)时返回主池。"""
        if self._closed:
            return self._main_pool
        if tenant_id == _PLATFORM_TENANT_ID:
            # 平台作用域不是业务租户,不合成 DSN(见 _PLATFORM_TENANT_ID 说明)。
            return self._main_pool
        dsn = self._directory.resolve(tenant_id)
        if dsn is None:
            # 目录未命中:异步解析(可能建池),失败回落主池
            dsn = await self._directory.ensure(tenant_id)
        if dsn is None:
            return self._main_pool
        return await self._get_or_create(tenant_id, dsn)

    async def pool_for_current(self) -> asyncpg.Pool:
        """UoW 工厂适配:按当前租户上下文(contextvar)取池,无上下文用主池。"""
        from agentos.infrastructure.postgres.tenant_context import current_tenant_id

        tenant_id = current_tenant_id()
        if tenant_id is None:
            return self._main_pool
        return await self.pool_for(tenant_id)

    def pool_for_sync(self, tenant_id: str) -> asyncpg.Pool:
        """同步取池(仅缓存命中路径);未命中返回主池,不发 IO。

        供无法 await 的同步回调;未命中场景由上游 ensure 预热后即命中。
        """
        if tenant_id == _PLATFORM_TENANT_ID:
            return self._main_pool
        pool = self._pools.get(tenant_id)
        if pool is not None:
            self._last_used[tenant_id] = time.monotonic()
            self._pools.move_to_end(tenant_id)
            return pool
        return self._main_pool

    async def _get_or_create(self, tenant_id: str, dsn: str) -> asyncpg.Pool:
        async with self._lock:
            pool = self._pools.get(tenant_id)
            if pool is not None:
                self._last_used[tenant_id] = time.monotonic()
                self._pools.move_to_end(tenant_id)
                return pool
            await self._evict_if_needed()
            pool = await asyncpg.create_pool(
                dsn,
                min_size=self._pool_min,
                max_size=self._pool_max,
                command_timeout=30,
            )
            self._pools[tenant_id] = pool
            self._last_used[tenant_id] = time.monotonic()
            LOGGER.info("租户连接池已创建：%s（活跃池 %d）", tenant_id, len(self._pools))
            return pool

    async def _evict_if_needed(self) -> None:
        while len(self._pools) >= self._cache_size:
            victim = next(iter(self._pools))
            last = self._last_used.get(victim, 0.0)
            if time.monotonic() - last < self._idle_seconds:
                # 全部活跃:仍需淘汰最久未用的(容量硬上限优先于空闲阈值)
                LOGGER.warning("租户池缓存已达上限，淘汰最久未用池：%s", victim)
            await self._close_pool(victim)

    async def _close_pool(self, tenant_id: str) -> None:
        pool = self._pools.pop(tenant_id, None)
        self._last_used.pop(tenant_id, None)
        if pool is not None:
            try:
                await pool.close()
                LOGGER.info("租户连接池已回收：%s", tenant_id)
            except Exception:
                LOGGER.exception("关闭租户池失败：%s", tenant_id)

    async def reclaim_idle(self) -> None:
        """回收超过空闲阈值的池(由组装层周期调用或惰性触发)。"""
        now = time.monotonic()
        idle = [
            tenant
            for tenant, last in self._last_used.items()
            if now - last > self._idle_seconds and tenant in self._pools
        ]
        async with self._lock:
            for tenant in idle:
                await self._close_pool(tenant)

    async def known_tenant_pools(self) -> list[tuple[str, asyncpg.Pool]]:
        """控制面扇出:枚举 (tenant_id, pool)。单库模式返回空列表。

        不在目录里的租户(从未访问过)按目录 DSN 现建;目录解析失败的跳过。
        """
        if not self._directory.multi_db_enabled:
            return []
        entries = await self._directory.list_tenant_databases()
        result: list[tuple[str, asyncpg.Pool]] = []
        for tenant_id, dsn in entries:
            if dsn is None:
                continue
            result.append((tenant_id, await self._get_or_create(tenant_id, dsn)))
        return result

    async def aclose_all(self) -> None:
        """关闭全部租户池(不关主池;主池由组装层管理)。"""
        self._closed = True
        async with self._lock:
            for tenant in list(self._pools):
                await self._close_pool(tenant)
