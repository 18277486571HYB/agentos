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


class TenantBuiltinBootstrap:
    """实现 TenantBootstrapPort:按租户取库并幂等预装内置数据。"""

    def __init__(self, pool_manager: _PoolManagerPort) -> None:
        self._pool_manager = pool_manager

    async def bootstrap(self, tenant_id: str) -> None:
        pool = await self._pool_manager.pool_for(tenant_id)
        # 与既有组装点同款 cast:PostgresUnitOfWork 的 __aexit__ 与 Port
        # 存在既有的协变差异,统一在边界收口。
        uow_factory = cast(
            Callable[[], UnitOfWork],
            lambda: PostgresUnitOfWork(pool),
        )
        await bootstrap_builtin_plugins(uow_factory)
        LOGGER.info("租户库内置数据已引导：%s", tenant_id)
