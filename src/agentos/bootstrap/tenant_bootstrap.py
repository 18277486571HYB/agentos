"""租户库内置数据引导:新建租户库后立即预装平台内置插件/工具。

拆库后平台内置行只写在控制库,租户库的 tool_registry 为空会让该租户的
会话工具全部无法注入。worker 启动时会扫一遍全部租户库(兜底),这里负责
运行中新建租户的即时引导,避免必须重启 worker 才能用工具。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol, cast

from agentos.bootstrap.builtin_plugins import bootstrap_builtin_plugins
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

LOGGER = logging.getLogger(__name__)


class _PoolManagerPort(Protocol):
    async def pool_for(self, tenant_id: str) -> asyncpg.Pool: ...


class _PlatformPluginSyncPort(Protocol):
    async def sync_to(self, tenant_id: str) -> None: ...


class _ToolVisibilitySyncPort(Protocol):
    async def apply_to(self, tenant_id: str, pool: asyncpg.Pool) -> int: ...


class TenantBuiltinBootstrap:
    """实现 TenantBootstrapPort:按租户取库并幂等预装内置数据。"""

    def __init__(
        self,
        pool_manager: _PoolManagerPort,
        platform_plugin_sync: _PlatformPluginSyncPort | None = None,
        tool_visibility_sync: _ToolVisibilitySyncPort | None = None,
    ) -> None:
        self._pool_manager = pool_manager
        self._platform_plugin_sync = platform_plugin_sync
        self._tool_visibility_sync = tool_visibility_sync

    async def bootstrap(self, tenant_id: str) -> None:
        pool = await self._pool_manager.pool_for(tenant_id)
        # 与既有组装点同款 cast:PostgresUnitOfWork 的 __aexit__ 与 Port
        # 存在既有的协变差异,统一在边界收口。
        uow_factory = cast(
            Callable[[], UnitOfWork],
            lambda: PostgresUnitOfWork(pool),
        )
        await bootstrap_builtin_plugins(uow_factory)
        # 内置插件之外，管理员上传的平台插件也要立刻进来，否则新租户
        # 的会话看不到这些工具，必须等 API 重启。
        if self._platform_plugin_sync is not None:
            await self._platform_plugin_sync.sync_to(tenant_id)
        # 内置工具的可见范围是平台级的：新库刚按代码默认值插入 public，
        # 这里要把平台上已设为 internal 的工具改回来，否则等于又放开了。
        if self._tool_visibility_sync is not None:
            await self._tool_visibility_sync.apply_to(tenant_id, pool)
        LOGGER.info("租户库内置数据已引导：%s", tenant_id)
