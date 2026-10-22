"""租户分库组装助手:API 与 Worker 共用的 Directory/PoolManager 构建。

多库模式判定:AGENTOS_TENANT_DATABASE_URL_TEMPLATE 非空即启用;
否则 PoolManager 仍可用(一切 pool_for 都回落主池),行为等同单库。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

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
