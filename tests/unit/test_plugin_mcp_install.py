"""外部 MCP 插件的安装/卸载：工具清单必须来自服务端 tools/list。

覆盖的目标只有一个：插件安装时不再依赖 manifest 手写工具声明，而是由
MCP 服务端返回的真实清单写入 tool_registry；服务端不可达时安装失败，
不留下「插件已装但工具不存在」的半成品。
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.plugin_governance import compute_manifest_hash
from agentos.application.plugin_service import PluginService
from agentos.domain.errors import InvalidArgumentError
from agentos.domain.plugin import Plugin, PluginManifest
from agentos.domain.tool import Tool, ToolStatus

TENANT = "tenant-a"
ENDPOINT = "https://plugin.example.com/mcp"


class _Plugins:
    def __init__(self, plugin: Plugin) -> None:
        self.plugin = plugin

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> None:
        return None

    async def get(self, plugin_id: uuid.UUID, tenant_id: str) -> Plugin | None:
        if self.plugin.id == plugin_id and self.plugin.tenant_id == tenant_id:
            return self.plugin
        return None

    async def save(self, plugin: Plugin) -> None:
        self.plugin = plugin


class _Tools:
    def __init__(self) -> None:
        self.saved: dict[str, Tool] = {}

    async def get_any_by_name(self, name: str, tenant_id: str) -> Tool | None:
        tool = self.saved.get(name)
        return tool if tool is not None and tool.tenant_id == tenant_id else None

    async def save(self, tool: Tool) -> None:
        self.saved[tool.name] = tool


class _Uow:
    def __init__(self, plugin: Plugin) -> None:
        self.plugins = _Plugins(plugin)
        self.tools = _Tools()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None


class _Lister:
    def __init__(self, tools: list[dict[str, Any]] | None = None) -> None:
        self.tools = (
            tools
            if tools is not None
            else [
                {
                    "name": "demo.echo",
                    "description": "回显文本",
                    "input_schema": {
                        "type": "object",
                        "properties": {"text": {"type": "string"}},
                    },
                },
                {"name": "demo.now", "description": "当前时间", "input_schema": {"type": "object"}},
            ]
        )
        self.calls: list[tuple[str, dict[str, str] | None]] = []

    async def list_tools(
        self, endpoint: str, *, headers: dict[str, str] | None = None
    ) -> list[dict[str, Any]]:
        self.calls.append((endpoint, headers))
        return self.tools


def _active_plugin(*, endpoint: str = ENDPOINT, metadata: dict[str, Any] | None = None) -> Plugin:
    return Plugin.create_active(
        tenant_id=TENANT,
        manifest=PluginManifest(
            name="com.acme.mcp",
            display_name="Acme MCP",
            version="1.0.0",
            description="",
            tools=[],
            required_scopes=["agentos.tool.read"],
            entry_endpoint=endpoint,
            manifest_hash=compute_manifest_hash(
                manifest_name="com.acme.mcp",
                version="1.0.0",
                tool_definitions=[],
                entry_endpoint=endpoint,
            ),
            tool_definitions=(),
        ),
        metadata=metadata or {},
    )


@pytest.mark.asyncio
async def test_install_pulls_tools_from_mcp_server() -> None:
    plugin = _active_plugin(metadata={"mcp_headers": {"Authorization": "Bearer x"}})
    uow = _Uow(plugin)
    lister = _Lister()
    service = PluginService(lambda: uow, tool_lister=lister)

    installed = await service.install_plugin(plugin_id=plugin.id, tenant_id=TENANT)

    assert lister.calls == [(ENDPOINT, {"Authorization": "Bearer x"})]
    assert installed.metadata["discovered_tools"] == ["demo.echo", "demo.now"]

    assert set(uow.tools.saved) == {"demo.echo", "demo.now"}
    echo = uow.tools.saved["demo.echo"]
    assert echo.status is ToolStatus.ACTIVE
    assert echo.runtime_endpoint == ENDPOINT
    assert echo.metadata["plugin_id"] == str(plugin.id)
    assert echo.metadata["required_scopes"] == ["agentos.tool.read"]
    assert echo.metadata["mcp_headers"] == {"Authorization": "Bearer x"}
    assert echo.schema.input_schema["properties"]["text"]["type"] == "string"


@pytest.mark.asyncio
async def test_install_without_lister_rejects_external_plugin() -> None:
    plugin = _active_plugin()
    service = PluginService(lambda: _Uow(plugin))

    with pytest.raises(InvalidArgumentError, match="MCP 工具发现"):
        await service.install_plugin(plugin_id=plugin.id, tenant_id=TENANT)


@pytest.mark.asyncio
async def test_install_rejects_empty_tool_list() -> None:
    plugin = _active_plugin()
    service = PluginService(lambda: _Uow(plugin), tool_lister=_Lister(tools=[]))

    with pytest.raises(InvalidArgumentError, match="未返回任何工具"):
        await service.install_plugin(plugin_id=plugin.id, tenant_id=TENANT)


@pytest.mark.asyncio
async def test_uninstall_disables_discovered_tools() -> None:
    plugin = _active_plugin()
    uow = _Uow(plugin)
    service = PluginService(lambda: uow, tool_lister=_Lister())
    installed = await service.install_plugin(plugin_id=plugin.id, tenant_id=TENANT)

    await service.uninstall_plugin(plugin_id=installed.id, tenant_id=TENANT)

    assert {tool.status for tool in uow.tools.saved.values()} == {ToolStatus.DISABLED}


@pytest.mark.asyncio
async def test_builtin_plugin_install_uses_declared_tools_without_network() -> None:
    """inprocess:// 内置插件不连 MCP，工具来自代码声明。"""
    definitions = ({"name": "document.read_text", "input_schema": {}},)
    plugin = Plugin.create_active(
        tenant_id="__platform__",
        manifest=PluginManifest(
            name="com.chatmov.builtin.document",
            display_name="内置",
            version="1.0.0",
            description="",
            tools=["document.read_text"],
            required_scopes=[],
            entry_endpoint="inprocess://document",
            manifest_hash=compute_manifest_hash(
                manifest_name="com.chatmov.builtin.document",
                version="1.0.0",
                tool_definitions=definitions,
                entry_endpoint="inprocess://document",
            ),
            tool_definitions=definitions,
        ),
    )
    uow = _Uow(plugin)
    lister = _Lister()
    service = PluginService(lambda: uow, tool_lister=lister)

    await service.install_plugin(plugin_id=plugin.id, tenant_id="__platform__")

    assert lister.calls == []
    assert set(uow.tools.saved) == {"document.read_text"}
