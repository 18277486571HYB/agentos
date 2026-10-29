"""平台内置工具可见范围向所有库的传播（分库模式）。

``tool_registry`` 的 ``__platform__`` 行在分库部署下每个租户库各有一份副本，
可见范围判定（``grant_authorized_names.sql``）只在单库内成立。如果只改当前
租户库，就会出现「A 租户把内部工具设为受限、B 租户仍是公开」——这正好违背
了「内部工具不能给普通用户用」的初衷。

因此内置工具的 ``visibility`` 是**平台级**的：改一次就写进每个库的
``__platform__`` 行。租户自有插件工具的行只存在于该租户库，fan-out 找不到
任何行，天然不受影响。逐个授权（``os_tool_grants``）仍是租户级的。

触发点：
- 平台管理员调整可见范围后立即传播（``fan_out``）；
- 新建租户库引导内置工具后补一次（``apply_to``），否则新租户会以代码默认的
  ``public`` 起步，等于把平台收起来的工具又放开。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

from agentos.domain.tool import ToolVisibility
from agentos.infrastructure.postgres.tenant_context import tenant_scope

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

LOGGER = logging.getLogger(__name__)

PLATFORM_TENANT_ID = "__platform__"

_SET_VISIBILITY = """
UPDATE tool_registry
   SET visibility = $2,
       updated_at = now()
 WHERE tenant_id = '__platform__'
   AND name = $1
"""

_INTERNAL_NAMES = """
SELECT name
  FROM tool_registry
 WHERE tenant_id = '__platform__'
   AND visibility = 'internal'
"""


class _PoolManagerPort(Protocol):
    @property
    def multi_db_enabled(self) -> bool: ...

    async def known_tenant_pools(self) -> list[tuple[str, asyncpg.Pool]]: ...


class PlatformToolVisibilitySync:
    """把内置工具的可见范围写到所有库；单库模式是空操作。"""

    def __init__(self, *, main_pool: asyncpg.Pool, pool_manager: _PoolManagerPort) -> None:
        self._main_pool = main_pool
        self._pool_manager = pool_manager

    async def fan_out(self, *, tool_name: str, visibility: ToolVisibility) -> int:
        """把 tool_name 的可见范围写入控制库与每个租户库，返回实际改动的库数。"""
        if not self._pool_manager.multi_db_enabled:
            # 单库：调用方的事务已经覆盖唯一的一份数据。
            return 0
        pools = [self._main_pool]
        pools.extend(pool for _, pool in await self._pool_manager.known_tenant_pools())
        applied = 0
        for pool in pools:
            try:
                with tenant_scope(PLATFORM_TENANT_ID):
                    await pool.execute(_SET_VISIBILITY, tool_name, visibility.value)
                applied += 1
            except Exception:
                # 单个库失败不能回滚已成功的库，也不能阻断请求：记录后继续，
                # 运维可按日志补跑（fan_out 幂等）。
                LOGGER.exception(
                    "内置工具可见范围传播失败（该库跳过）", extra={"tool_name": tool_name}
                )
        LOGGER.info(
            "内置工具可见范围已传播",
            extra={"tool_name": tool_name, "visibility": visibility.value, "databases": applied},
        )
        return applied

    async def apply_to(self, tenant_id: str, pool: asyncpg.Pool) -> int:
        """新库引导后补齐内置工具的受限状态，返回被标记为 internal 的工具数。

        只搬 ``internal``：``public`` 是代码默认值，新建库本来就以它起步，无需写。
        """
        if not self._pool_manager.multi_db_enabled:
            return 0
        with tenant_scope(PLATFORM_TENANT_ID):
            rows = await self._main_pool.fetch(_INTERNAL_NAMES)
            for row in rows:
                await pool.execute(_SET_VISIBILITY, str(row["name"]), ToolVisibility.INTERNAL.value)
        if rows:
            LOGGER.info(
                "新租户库已同步内置工具受限范围：%d 个",
                len(rows),
                extra={"tenant_id": tenant_id},
            )
        return len(rows)
