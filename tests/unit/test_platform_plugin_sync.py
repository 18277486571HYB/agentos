"""平台插件跨库传播的回归测试。

分库模式下控制库里的管理员插件必须复制进租户库：工具可见性 SQL
（``tenant_id IN ($1, '__platform__')``）只在单库内成立，不复制的话租户
会话的工具清单里根本没有这些工具。这里守住三条规则：

- 内置插件不参与传播（由 bootstrap_builtin_plugins 负责）；
- 目标库已有同版本行时复用它的 id，避免撞 ``UNIQUE (tenant_id, name, version)``；
- 工具 metadata 的 ``plugin_id`` 改写成目标库的插件 id，卸载时才能精确归属。
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from agentos.bootstrap.platform_plugin_sync import PlatformPluginSync, _apply_uow, _Snapshot
from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus
from agentos.domain.tool import RiskLevel, Tool, ToolOrigin, ToolSchema, ToolStatus


def _plugin(
    name: str, *, version: str = "1.0.0", tool_names: tuple[str, ...] = ("demo.echo",)
) -> Plugin:
    now = datetime.now(UTC)
    return Plugin(
        id=uuid.uuid4(),
        tenant_id="__platform__",
        manifest=PluginManifest(
            name=name,
            display_name=name,
            version=version,
            description="",
            tools=list(tool_names),
            required_scopes=[],
            entry_endpoint="https://127.0.0.1:50071",
            manifest_hash="0" * 64,
            tool_definitions=tuple(
                {"name": tool_name, "description": "", "input_schema": {}, "risk_level": "low"}
                for tool_name in tool_names
            ),
        ),
        status=PluginStatus.INSTALLED,
        signed_by=None,
        metadata={},
        created_at=now,
        updated_at=now,
    )


def _tool(name: str, plugin: Plugin) -> Tool:
    tool = Tool.create(
        tenant_id="__platform__",
        name=name,
        display_name=name,
        description="",
        version=plugin.manifest.version,
        risk_level=RiskLevel.LOW,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint=plugin.manifest.entry_endpoint,
        metadata={"plugin_id": str(plugin.id)},
        origin=ToolOrigin.EXTERNAL,
    ).publish()
    assert tool.status == ToolStatus.ACTIVE
    return tool


class _FakePluginRepo:
    def __init__(self, plugins: list[Plugin]) -> None:
        self._plugins = plugins
        self.saved: list[Plugin] = []

    async def list_by_tenant(self, _tenant_id: str, status: object = None) -> list[Plugin]:
        return list(self._plugins)

    async def get_by_name_version(self, name: str, version: str, _tenant_id: str) -> Plugin | None:
        for plugin in self._plugins:
            if plugin.manifest.name == name and plugin.manifest.version == version:
                return plugin
        return None

    async def save(self, plugin: Plugin) -> None:
        self.saved.append(plugin)


class _FakeToolRepo:
    def __init__(self, tools: list[Tool]) -> None:
        self._tools = tools
        self.saved: list[Tool] = []

    async def get_any_by_name(self, name: str, _tenant_id: str) -> Tool | None:
        for tool in self._tools:
            if tool.name == name:
                return tool
        return None

    async def save(self, tool: Tool) -> None:
        self.saved.append(tool)


class _FakeUow:
    def __init__(self, plugins: list[Plugin], tools: list[Tool]) -> None:
        self.plugins = _FakePluginRepo(plugins)
        self.tools = _FakeToolRepo(tools)
        self.committed = False

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


class _FakePools:
    multi_db_enabled = True

    def __init__(self, tenant_ids: list[str]) -> None:
        self._tenant_ids = tenant_ids

    async def known_tenant_pools(self) -> list[tuple[str, Any]]:
        return [(tenant_id, object()) for tenant_id in self._tenant_ids]

    async def pool_for(self, _tenant_id: str) -> Any:
        return object()


def test_snapshot_skips_builtin_plugins() -> None:
    builtin = _plugin("com.chatmov.builtin.demo")
    custom = _plugin("com.acme.demo")
    source = _FakeUow([builtin, custom], [_tool("demo.echo", custom)])
    sync = PlatformPluginSync(
        source_uow_factory=lambda: source,  # type: ignore[arg-type,return-value]
        pool_manager=_FakePools([]),  # type: ignore[arg-type]
    )

    snapshot = asyncio.run(sync._snapshot())

    assert [plugin.manifest.name for plugin, _ in snapshot.plugins] == ["com.acme.demo"]
    assert len(snapshot.plugins[0][1]) == 1


def test_apply_reuses_existing_ids_and_rewrites_plugin_id() -> None:
    plugin = _plugin("com.acme.demo")
    tool = _tool("demo.echo", plugin)
    snapshot = _Snapshot()
    snapshot.plugins.append((plugin, [tool]))

    # 目标库里已有同版本行，但 id 不同（例如历史上本租户自己装过）
    local_plugin = replace(plugin, id=uuid.uuid4())
    local_tool = replace(tool, id=uuid.uuid4(), metadata={"plugin_id": str(local_plugin.id)})
    target = _FakeUow([local_plugin], [local_tool])

    asyncio.run(_apply_uow(target, snapshot))  # type: ignore[arg-type]

    assert target.committed is True
    assert [item.id for item in target.plugins.saved] == [local_plugin.id]
    saved_tool = target.tools.saved[0]
    assert saved_tool.id == local_tool.id
    assert saved_tool.metadata["plugin_id"] == str(local_plugin.id)
    assert saved_tool.tenant_id == "__platform__"


def test_sync_all_is_noop_in_single_db_mode() -> None:
    class _SingleDbPools(_FakePools):
        multi_db_enabled = False

    sync = PlatformPluginSync(
        source_uow_factory=lambda: _FakeUow([], []),  # type: ignore[arg-type,return-value]
        pool_manager=_SingleDbPools(["chatmov-primary"]),  # type: ignore[arg-type]
    )

    assert asyncio.run(sync.sync_all()) == 0
