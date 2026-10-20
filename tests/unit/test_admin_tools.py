"""管理域只读工具（admin_tools）单元测试。

覆盖：
1. 租户取自执行器注入的受信任上下文，不接受模型参数指定。
2. 过滤条件透传到应用服务（插件名下钻、来源、状态、关键字）。
3. 分页：limit 收敛、offset 切片、尾注给出下一页 offset。
4. 非法枚举值回落为「未过滤」，而不是让整次查询失败。
5. 未装配 UoW 工厂时给出可定位的错误。

全部使用假 UoW，不连数据库。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from agentos.application.observability_queries import MAX_LIST_LIMIT
from agentos.domain.plugin import Plugin, PluginManifest, PluginStatus
from agentos.domain.tool import RiskLevel, Tool, ToolOrigin, ToolSchema, ToolStatus
from agentos.infrastructure.tools import admin_tools
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

_NOW = datetime(2026, 10, 20, 9, 0, tzinfo=UTC)


def _plugin(name: str, *, tools: list[str], tenant_id: str = "__platform__") -> Plugin:
    return Plugin(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        manifest=PluginManifest(
            name=name,
            display_name=f"{name} 显示名",
            version="1.0.0",
            description="描述" * 200,
            tools=tools,
            required_scopes=[],
            entry_endpoint="inprocess://demo",
            manifest_hash="h" * 64,
        ),
        status=PluginStatus.INSTALLED,
        signed_by=None,
        metadata={},
        created_at=_NOW,
        updated_at=_NOW,
    )


def _tool(name: str, *, status: ToolStatus = ToolStatus.ACTIVE) -> Tool:
    return Tool(
        id=uuid.uuid4(),
        tenant_id="__platform__",
        name=name,
        display_name=name,
        description="工具描述",
        version="1.0.0",
        status=status,
        risk_level=RiskLevel.LOW,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint="inprocess://demo",
        metadata={},
        created_at=_NOW,
        updated_at=_NOW,
        origin=ToolOrigin.BUILTIN,
    )


class _Plugins:
    def __init__(self, plugins: list[Plugin]) -> None:
        self._plugins = plugins
        self.calls: list[dict[str, Any]] = []

    async def list_by_tenant(
        self, tenant_id: str, *, status: PluginStatus | None = None
    ) -> list[Plugin]:
        self.calls.append({"tenant_id": tenant_id, "status": status})
        return list(self._plugins)


class _Tools:
    def __init__(self, tools: list[Tool]) -> None:
        self._tools = tools
        self.list_calls: list[dict[str, Any]] = []
        self.count_calls: list[dict[str, Any]] = []

    async def list(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Tool]:
        self.list_calls.append(
            {
                "tenant_id": tenant_id,
                "origin": origin,
                "status": status,
                "query": query,
                "plugin": plugin,
                "limit": limit,
                "offset": offset,
            }
        )
        return self._tools[offset : offset + limit]

    async def count(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
    ) -> int:
        self.count_calls.append(
            {
                "tenant_id": tenant_id,
                "origin": origin,
                "status": status,
                "query": query,
                "plugin": plugin,
            }
        )
        return len(self._tools)


class _Uow:
    def __init__(self, *, plugins: list[Plugin], tools: list[Tool]) -> None:
        self.plugins = _Plugins(plugins)
        self.tools = _Tools(tools)

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


@pytest.fixture(autouse=True)
def _reset_factory() -> None:
    admin_tools.set_uow_factory(None)


def _ctx(tenant_id: str = "tenant-a") -> ToolInvocationContext:
    return ToolInvocationContext(tenant_id=tenant_id)


@pytest.mark.asyncio
async def test_list_plugins_uses_trusted_tenant_and_renders_tools() -> None:
    uow = _Uow(
        plugins=[
            _plugin("com.demo.alpha", tools=["alpha.one", "alpha.two"]),
            _plugin("com.tenant.own", tools=[], tenant_id="tenant-a"),
        ],
        tools=[],
    )
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await admin_tools.admin_list_plugins({"tenant_id": "tenant-b"}, _ctx("tenant-a"))

    assert uow.plugins.calls[0]["tenant_id"] == "tenant-a"
    assert "com.demo.alpha" in text
    assert "工具=2" in text
    assert "归属=内置" in text
    assert "归属=租户" in text
    assert "alpha.one" in text


@pytest.mark.asyncio
async def test_list_plugins_ignores_illegal_status() -> None:
    uow = _Uow(plugins=[_plugin("com.demo.alpha", tools=[])], tools=[])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    await admin_tools.admin_list_plugins({"status": "不存在"}, _ctx())

    assert uow.plugins.calls[0]["status"] is None


@pytest.mark.asyncio
async def test_list_plugins_paginates_in_memory_with_next_offset() -> None:
    plugins = [_plugin(f"com.demo.p{i}", tools=[]) for i in range(5)]
    uow = _Uow(plugins=plugins, tools=[])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await admin_tools.admin_list_plugins({"limit": 2, "offset": 2}, _ctx())

    assert "共 5 个" in text
    assert "com.demo.p2" in text and "com.demo.p3" in text
    assert "com.demo.p1" not in text
    assert "offset=4" in text


@pytest.mark.asyncio
async def test_list_plugins_empty_hint() -> None:
    uow = _Uow(plugins=[], tools=[])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await admin_tools.admin_list_plugins({}, _ctx())

    assert "没有可见的插件" in text


@pytest.mark.asyncio
async def test_list_tools_passes_filters_and_clamps_limit() -> None:
    uow = _Uow(plugins=[], tools=[_tool("document.read_text")])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    await admin_tools.admin_list_tools(
        {
            "plugin": " com.chatmov.builtin.document ",
            "origin": "builtin",
            "status": "disabled",
            "q": "  read ",
            "limit": 999,
            "offset": "3",
        },
        _ctx("tenant-a"),
    )

    call = uow.tools.list_calls[0]
    assert call["tenant_id"] == "tenant-a"
    assert call["plugin"] == "com.chatmov.builtin.document"
    assert call["origin"] is ToolOrigin.BUILTIN
    assert call["status"] is ToolStatus.DISABLED
    assert call["query"] == "read"
    assert call["limit"] == MAX_LIST_LIMIT
    assert call["offset"] == 3


@pytest.mark.asyncio
async def test_list_tools_illegal_enum_falls_back_to_no_filter() -> None:
    uow = _Uow(plugins=[], tools=[])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    await admin_tools.admin_list_tools({"origin": "外星", "status": "鬼"}, _ctx())

    call = uow.tools.list_calls[0]
    assert call["origin"] is None
    assert call["status"] is None


@pytest.mark.asyncio
async def test_list_tools_renders_footer_for_remaining_pages() -> None:
    uow = _Uow(plugins=[], tools=[_tool(f"demo.t{i}") for i in range(4)])
    admin_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await admin_tools.admin_list_tools({"limit": 2, "offset": 0}, _ctx())

    assert "共 4 个" in text
    assert "offset=2" in text
    assert "origin=builtin" in text
    assert "status=active" in text


@pytest.mark.asyncio
async def test_tools_fail_loudly_when_factory_missing() -> None:
    with pytest.raises(RuntimeError, match="set_uow_factory"):
        await admin_tools.admin_list_plugins({}, _ctx())
