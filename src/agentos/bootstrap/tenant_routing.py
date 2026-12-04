"""租户分库组装助手:API 与 Worker 共用的 Directory/PoolManager 构建。

多库模式判定:AGENTOS_TENANT_DATABASE_URL_TEMPLATE 非空即启用;
否则 PoolManager 仍可用(一切 pool_for 都回落主池),行为等同单库。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, cast

from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.postgres.tenant_directory import TenantDatabaseDirectory
from agentos.infrastructure.postgres.tenant_pool_manager import TenantPoolManager

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

    from agentos.bootstrap.config import AppConfig

LOGGER = logging.getLogger(__name__)


def build_tenant_pool_manager(
    config: AppConfig,
    *,
    main_pool: asyncpg.Pool,
    control_pool: asyncpg.Pool,
) -> TenantPoolManager:
    """构建租户池管理器;模板为空时同样返回实例(单库兼容模式)。"""
    directory = TenantDatabaseDirectory(
        control_pool=control_pool,
        template=config.tenant_database_url_template,
    )
    manager = TenantPoolManager(
        main_pool=main_pool,
        directory=directory,
        cache_size=config.tenant_pool_cache_size,
        idle_seconds=float(config.tenant_pool_idle_seconds),
        # 与主池同口径：工具调用按步骤并发，租户池过小会让并发事务排队等连接。
        pool_min_size=config.database_pool_min,
        pool_max_size=config.database_pool_max,
    )
    if directory.multi_db_enabled:
        LOGGER.info("租户分库路由已启用（模板含 {tenant_id} 占位）")
    else:
        LOGGER.info("未配置租户分库模板，运行于单库兼容模式")
    return manager


async def known_tenant_uow_factories(
    tenant_pools: TenantPoolManager,
) -> list[Callable[[], UnitOfWork]]:
    """枚举租户库并按库返回 UoW 工厂（控制面扇出的唯一入口）。

    多库模式逐租户库建池；单库兼容模式返回空列表，调用方按控制池单元素处理。
    """
    entries = await tenant_pools.known_tenant_pools()
    return [_pool_uow_factory(tenant_pool) for _, tenant_pool in entries]


def _pool_uow_factory(pool: asyncpg.Pool) -> Callable[[], UnitOfWork]:
    """按显式池构建 UoW 工厂（闭包绑定，避免循环变量默认值陷阱）。

    PostgresUnitOfWork 与 UnitOfWork Protocol 存在结构性不匹配（runner 内
    同款 cast 处理），这里显式标注后返回。
    """
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

    factory: Callable[[], UnitOfWork] = cast(
        Callable[[], UnitOfWork], lambda: PostgresUnitOfWork(pool)
    )
    return factory


async def list_authorization_tenant_ids(
    tenant_pools: TenantPoolManager,
    *,
    control_pool: asyncpg.Pool,
) -> list[str]:
    """枚举需要同步授权快照的租户 ID（API 与 Worker 共用）。

    多库模式取目录里的租户库；单库模式从控制库 tenants 表枚举 slug（都落主池）。
    不枚举的话启动后本地快照为空，所有工具调用默认拒绝。
    """
    if tenant_pools.multi_db_enabled:
        return [entry[0] for entry in await tenant_pools.known_tenant_pools()]
    try:
        rows = await control_pool.fetch("SELECT slug FROM tenants")
        return [str(row["slug"]) for row in rows]
    except Exception:
        LOGGER.exception("枚举待同步租户失败（单库模式）")
        return []
