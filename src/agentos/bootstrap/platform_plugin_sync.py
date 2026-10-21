"""平台级插件向租户库的传播（分库模式）。

工具可见性 SQL 只在**单库内**成立（``tenant_id IN ($1, '__platform__')``）。
分库之后控制库与租户库是不同数据库，管理员在平台作用域上传的插件只写进
控制库：租户库里既没有插件行也没有工具行，构建工具清单时查不到它们，
模型根本看不到这些工具。

这里把控制库中 ``__platform__`` 归主的**非内置**插件及其工具幂等复制进每个
租户库——行 id 保持不变，``ON CONFLICT (id) DO UPDATE`` 可重复重放。随代码
发布的内置插件仍由 ``bootstrap_builtin_plugins`` 负责，二者不重叠。

触发点：
- API 启动时对每个已知租户库跑一遍（补历史数据）；
- 平台作用域上传 / 安装 / 卸载插件后立即传播（新装的工具马上可见）；
- 新建租户库时由 ``TenantBuiltinBootstrap`` 调用（无需等重启）。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING, Protocol, cast

from agentos.domain.plugin import Plugin
from agentos.domain.tool import Tool
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

PLATFORM_TENANT_ID = "__platform__"


class _PoolManagerPort(Protocol):
    @property
    def multi_db_enabled(self) -> bool: ...

    async def pool_for(self, tenant_id: str) -> asyncpg.Pool: ...

    async def known_tenant_pools(self) -> list[tuple[str, asyncpg.Pool]]: ...


class PlatformPluginSync:
    """把控制库的平台插件复制到租户库；单库模式下是空操作。"""

    def __init__(
        self,
        *,
        source_uow_factory: Callable[[], UnitOfWork],
        pool_manager: _PoolManagerPort,
    ) -> None:
        self._source_uow_factory = source_uow_factory
        self._pool_manager = pool_manager

    async def sync_all(self) -> int:
        """同步到全部已知租户库，返回处理的库数量（单库模式为 0）。"""
        if not self._pool_manager.multi_db_enabled:
            return 0
        snapshot = await self._snapshot()
        if not snapshot.plugins:
            return 0
        entries = await self._pool_manager.known_tenant_pools()
        for tenant_id, pool in entries:
            try:
                await self._apply(pool, snapshot)
            except Exception:
                # 单个租户库失败不应阻断启动或其它租户的传播
                LOGGER.exception("平台插件传播失败（租户库跳过）", extra={"tenant_id": tenant_id})
        return len(entries)

    async def sync_to(self, tenant_id: str) -> None:
        """同步到指定租户库（新建租户时即时传播）。"""
        if not self._pool_manager.multi_db_enabled:
            return
        snapshot = await self._snapshot()
        if not snapshot.plugins:
            return
        pool = await self._pool_manager.pool_for(tenant_id)
        await self._apply(pool, snapshot)
        LOGGER.info(
            "平台插件已传播到租户库：%d 个插件",
            len(snapshot.plugins),
            extra={"tenant_id": tenant_id},
        )

    async def _snapshot(self) -> _Snapshot:
        """读取控制库中平台归主的插件与工具；内置插件由各自引导负责，跳过。"""
        uow = self._source_uow_factory()
        with tenant_scope(PLATFORM_TENANT_ID):
            async with uow as u:
                plugins = await u.plugins.list_by_tenant(PLATFORM_TENANT_ID)
                snapshot = _Snapshot()
                for plugin in plugins:
                    if plugin.builtin:
                        continue
                    tools: list[Tool] = []
                    for tool_name in plugin.manifest.tools:
                        tool = await u.tools.get_any_by_name(tool_name, PLATFORM_TENANT_ID)
                        if tool is not None:
                            tools.append(tool)
                    snapshot.plugins.append((plugin, tools))
        return snapshot

    async def _apply(self, pool: asyncpg.Pool, snapshot: _Snapshot) -> None:
        uow = PostgresUnitOfWork(pool)
        with tenant_scope(PLATFORM_TENANT_ID):
            async with uow as u:
                await _apply_uow(cast(_UowPort, u), snapshot)


async def _apply_uow(uow: _UowPort, snapshot: _Snapshot) -> None:
    """把快照写入一个库（事务内）；拆出来便于用假 UoW 做单测。"""
    for plugin, tools in snapshot.plugins:
        aligned = await _save_plugin(uow, plugin)
        for tool in tools:
            await _save_tool(uow, tool, aligned.id)
    await uow.commit()


class _PluginRepoPort(Protocol):
    async def get_by_name_version(
        self, name: str, version: str, tenant_id: str
    ) -> Plugin | None: ...

    async def save(self, plugin: Plugin) -> None: ...


class _ToolRepoPort(Protocol):
    async def get_any_by_name(self, name: str, tenant_id: str) -> Tool | None: ...

    async def save(self, tool: Tool) -> None: ...


class _UowPort(Protocol):
    plugins: _PluginRepoPort
    tools: _ToolRepoPort

    async def commit(self) -> None: ...


class _Snapshot:
    """一次读取的结果：插件 + 其工具，供多个租户库复用。"""

    __slots__ = ("plugins",)

    def __init__(self) -> None:
        self.plugins: list[tuple[Plugin, list[Tool]]] = []


async def _save_plugin(uow: _UowPort, plugin: Plugin) -> Plugin:
    """按唯一键对齐已有行：目标库若存在同版本的本地行，复用它的 id。

    ``UNIQUE (tenant_id, manifest_name, version)`` 不包含 id，直接插入会撞
    唯一约束；复用 id 后 upsert 走 ``ON CONFLICT (id) DO UPDATE``，以控制库
    的清单为准覆盖。
    """
    existing = await uow.plugins.get_by_name_version(
        plugin.manifest.name, plugin.manifest.version, PLATFORM_TENANT_ID
    )
    if existing is not None and existing.id != plugin.id:
        plugin = replace(plugin, id=existing.id)
    await uow.plugins.save(plugin)
    return plugin


async def _save_tool(uow: _UowPort, tool: Tool, plugin_id: object) -> None:
    """同上：按名称对齐 id，并把 ``plugin_id`` 改写成目标库里的插件 id。"""
    existing = await uow.tools.get_any_by_name(tool.name, PLATFORM_TENANT_ID)
    if existing is not None and existing.version == tool.version and existing.id != tool.id:
        tool = replace(tool, id=existing.id)
    metadata = dict(tool.metadata)
    metadata["plugin_id"] = str(plugin_id)
    if metadata != tool.metadata:
        tool = replace(tool, metadata=metadata)
    await uow.tools.save(tool)
