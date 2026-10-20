"""工具清单与上下线：领域状态迁移 + 应用服务 + 内置工具同步语义。

覆盖的关键回归：
- Tool.enable/disable 的状态机（下线可逆、非法迁移抛错）
- 内置工具被租户下线后，bootstrap 同步不得用新 ID 重建（否则下线决定被撤销）
- 插件安装重装同一版本不得撞 UNIQUE(tenant_id, name, version)
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tool import (
    RiskLevel,
    Tool,
    ToolOrigin,
    ToolSchema,
    ToolStatus,
    ToolStatusError,
)


def _make_tool(
    *,
    name: str = "demo.tool",
    status: ToolStatus = ToolStatus.ACTIVE,
    origin: ToolOrigin = ToolOrigin.EXTERNAL,
    tenant_id: str = "tenant-a",
    metadata: dict[str, Any] | None = None,
) -> Tool:
    now = datetime.now(UTC)
    return Tool(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        name=name,
        display_name=name,
        description="demo",
        version="1.0.0",
        status=status,
        risk_level=RiskLevel.LOW,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint="inprocess://demo",
        metadata=metadata or {},
        created_at=now,
        updated_at=now,
        origin=origin,
    )


# ──────────────────────────────────────────────
# 领域状态机
# ──────────────────────────────────────────────


def test_disable_then_enable_round_trip() -> None:
    tool = _make_tool()
    disabled = tool.disable()
    assert disabled.status == ToolStatus.DISABLED
    assert not disabled.is_callable
    assert disabled.id == tool.id, "上线/下线不得改变工具身份"

    enabled = disabled.enable()
    assert enabled.status == ToolStatus.ACTIVE
    assert enabled.is_callable


def test_disable_twice_conflicts() -> None:
    with pytest.raises(ToolStatusError):
        _make_tool(status=ToolStatus.DISABLED).disable()


def test_enable_only_from_disabled() -> None:
    with pytest.raises(ToolStatusError):
        _make_tool(status=ToolStatus.ACTIVE).enable()


def test_transitions_preserve_origin_and_metadata() -> None:
    tool = _make_tool(origin=ToolOrigin.BUILTIN, metadata={"builtin": True})
    assert tool.disable().origin == ToolOrigin.BUILTIN
    assert tool.disable().metadata == {"builtin": True}


def test_default_origin_is_external() -> None:
    """未显式指定来源的创建路径应落到 EXTERNAL，保持插件工具语义。"""
    tool = Tool.create(
        tenant_id="tenant-a",
        name="x",
        display_name="x",
        description="",
        version="1.0.0",
        risk_level=RiskLevel.LOW,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint="inprocess://x",
    )
    assert tool.origin == ToolOrigin.EXTERNAL


# ──────────────────────────────────────────────
# 应用服务（内存假 UoW）
# ──────────────────────────────────────────────


class _FakeTools:
    def __init__(self, tools: list[Tool]) -> None:
        self._tools = {t.id: t for t in tools}
        self._overrides: set[tuple[str, uuid.UUID]] = set()
        self._plugin_tools: dict[str, set[str]] = {}
        self.saved: list[Tool] = []

    async def get(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        """叠加本租户下线覆盖后的视图。"""
        tool = self._tools.get(tool_id)
        if tool is None or tool.tenant_id not in (tenant_id, "__platform__"):
            return None
        if (tenant_id, tool_id) in self._overrides:
            return tool.disable()
        return tool

    async def get_raw(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        tool = self._tools.get(tool_id)
        if tool and tool.tenant_id in (tenant_id, "__platform__"):
            return tool
        return None

    async def is_overridden(self, tool_id: uuid.UUID, tenant_id: str) -> bool:
        return (tenant_id, tool_id) in self._overrides

    async def add_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        self._overrides.add((tenant_id, tool_id))

    async def remove_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        self._overrides.discard((tenant_id, tool_id))

    async def get_any_by_name(self, name: str, tenant_id: str) -> Tool | None:
        for tool in self._tools.values():
            if tool.name == name and tool.tenant_id == tenant_id:
                return tool
        return None

    async def save(self, tool: Tool) -> None:
        self._tools[tool.id] = tool
        self.saved.append(tool)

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
        items = []
        keyword = (query or "").strip().lower()
        allowed = self._plugin_tools.get(plugin, set()) if plugin is not None else None
        for t in self._tools.values():
            if t.tenant_id not in (tenant_id, "__platform__"):
                continue
            view = t.disable() if (tenant_id, t.id) in self._overrides else t
            if origin is not None and view.origin != origin:
                continue
            if status is not None and view.status != status:
                continue
            if allowed is not None and view.name not in allowed:
                continue
            if keyword and not any(
                keyword in field.lower()
                for field in (view.name, view.display_name, view.description)
            ):
                continue
            items.append(view)
        return items[offset : offset + limit]

    async def count(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
    ) -> int:
        return len(
            await self.list(
                tenant_id,
                origin=origin,
                status=status,
                query=query,
                plugin=plugin,
                limit=10**6,
            )
        )


class _FakeUow:
    def __init__(self, tools: _FakeTools) -> None:
        self.tools = tools
        self.committed = False

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


def _service(tools: list[Tool]):  # type: ignore[no-untyped-def]
    from agentos.application.tool_registry_service import ToolRegistryService

    fake = _FakeTools(tools)
    return ToolRegistryService(uow_factory=lambda: _FakeUow(fake)), fake


@pytest.mark.asyncio
async def test_service_lists_only_visible_tools() -> None:
    own = _make_tool(name="own", tenant_id="tenant-a")
    builtin = _make_tool(name="builtin", tenant_id="__platform__", origin=ToolOrigin.BUILTIN)
    other = _make_tool(name="other", tenant_id="tenant-b")
    service, _ = _service([own, builtin, other])

    page = await service.list_tools(tenant_id="tenant-a")

    assert {t.name for t in page.items} == {"own", "builtin"}
    assert page.total == 2


@pytest.mark.asyncio
async def test_service_filters_by_origin() -> None:
    own = _make_tool(name="own", tenant_id="tenant-a")
    builtin = _make_tool(name="builtin", tenant_id="__platform__", origin=ToolOrigin.BUILTIN)
    service, _ = _service([own, builtin])

    page = await service.list_tools(tenant_id="tenant-a", origin=ToolOrigin.BUILTIN)

    assert [t.name for t in page.items] == ["builtin"]


@pytest.mark.asyncio
async def test_service_searches_name_and_description() -> None:
    """搜索对名称与描述都生效，且 total 与过滤后的结果一致。"""
    doc = _make_tool(name="document.read_text", tenant_id="tenant-a")
    ops = _make_tool(name="ops.list_events", tenant_id="tenant-a")
    service, _ = _service([doc, ops])

    by_name = await service.list_tools(tenant_id="tenant-a", query="docum")
    assert [t.name for t in by_name.items] == ["document.read_text"]
    assert by_name.total == 1

    by_description = await service.list_tools(tenant_id="tenant-a", query="DEMO")
    assert {t.name for t in by_description.items} == {"document.read_text", "ops.list_events"}

    no_match = await service.list_tools(tenant_id="tenant-a", query="不存在的关键字")
    assert no_match.items == [] and no_match.total == 0


@pytest.mark.asyncio
async def test_service_paginates_and_totals_whole_result_set() -> None:
    """分页取一页，total 必须是过滤后的全集大小，否则前端页码会算错。"""
    tools = [_make_tool(name=f"tool.{i:02d}", tenant_id="tenant-a") for i in range(7)]
    service, _ = _service(tools)

    first = await service.list_tools(tenant_id="tenant-a", limit=3, offset=0)
    assert len(first.items) == 3
    assert first.total == 7

    last = await service.list_tools(tenant_id="tenant-a", limit=3, offset=6)
    assert len(last.items) == 1
    assert last.total == 7

    beyond = await service.list_tools(tenant_id="tenant-a", limit=3, offset=21)
    assert beyond.items == []
    assert beyond.total == 7


@pytest.mark.asyncio
async def test_service_filters_by_plugin_declaration() -> None:
    """按插件过滤只返回该插件声明的工具，total 同步收窄。"""
    doc = _make_tool(name="document.read_text", tenant_id="tenant-a")
    pdf = _make_tool(name="document.write_pdf", tenant_id="tenant-a")
    ops = _make_tool(name="ops.list_events", tenant_id="tenant-a")
    service, tools = _service([doc, pdf, ops])
    tools._plugin_tools["com.chatmov.builtin.document"] = {
        "document.read_text",
        "document.write_pdf",
    }

    page = await service.list_tools(
        tenant_id="tenant-a", plugin="com.chatmov.builtin.document"
    )
    assert {t.name for t in page.items} == {"document.read_text", "document.write_pdf"}
    assert page.total == 2

    unknown = await service.list_tools(tenant_id="tenant-a", plugin="com.unknown")
    assert unknown.items == [] and unknown.total == 0


@pytest.mark.asyncio
async def test_service_disable_then_enable() -> None:
    tool = _make_tool(tenant_id="tenant-a")
    service, _ = _service([tool])

    disabled = await service.disable_tool(tenant_id="tenant-a", tool_id=tool.id)
    assert disabled.status == ToolStatus.DISABLED

    enabled = await service.enable_tool(tenant_id="tenant-a", tool_id=tool.id)
    assert enabled.status == ToolStatus.ACTIVE


@pytest.mark.asyncio
async def test_disabling_builtin_does_not_affect_other_tenants() -> None:
    """内置工具由所有租户共享，租户下线必须只影响自己。"""
    builtin = _make_tool(
        name="ops.list_events", tenant_id="__platform__", origin=ToolOrigin.BUILTIN
    )
    fake = _FakeTools([builtin])
    from agentos.application.tool_registry_service import ToolRegistryService

    service = ToolRegistryService(uow_factory=lambda: _FakeUow(fake))

    disabled = await service.disable_tool(tenant_id="tenant-a", tool_id=builtin.id)
    assert disabled.status == ToolStatus.DISABLED

    # 共享行原封不动
    raw = await fake.get_raw(builtin.id, "__platform__")
    assert raw is not None and raw.status == ToolStatus.ACTIVE
    assert fake.saved == []

    # 别的租户照常可见可用
    other_view = await fake.get(builtin.id, "tenant-b")
    assert other_view is not None and other_view.status == ToolStatus.ACTIVE

    enabled = await service.enable_tool(tenant_id="tenant-a", tool_id=builtin.id)
    assert enabled.status == ToolStatus.ACTIVE
    assert not await fake.is_overridden(builtin.id, "tenant-a")


@pytest.mark.asyncio
async def test_tenant_cannot_reopen_globally_disabled_builtin() -> None:
    """平台已全局下线的内置工具，租户不能通过覆盖重新打开。"""
    builtin = _make_tool(
        name="ops.list_events",
        tenant_id="__platform__",
        origin=ToolOrigin.BUILTIN,
        status=ToolStatus.DISABLED,
    )
    fake = _FakeTools([builtin])
    await fake.add_override(builtin.id, "tenant-a")
    from agentos.application.tool_registry_service import ToolRegistryService

    service = ToolRegistryService(uow_factory=lambda: _FakeUow(fake))
    with pytest.raises(ConflictError):
        await service.enable_tool(tenant_id="tenant-a", tool_id=builtin.id)
    assert await fake.is_overridden(builtin.id, "tenant-a"), "失败的启用不得解除覆盖"


@pytest.mark.asyncio
async def test_duplicate_override_disables_conflict() -> None:
    builtin = _make_tool(
        name="ops.list_events", tenant_id="__platform__", origin=ToolOrigin.BUILTIN
    )
    fake = _FakeTools([builtin])
    await fake.add_override(builtin.id, "tenant-a")
    from agentos.application.tool_registry_service import ToolRegistryService

    service = ToolRegistryService(uow_factory=lambda: _FakeUow(fake))
    with pytest.raises(ConflictError):
        await service.disable_tool(tenant_id="tenant-a", tool_id=builtin.id)


@pytest.mark.asyncio
async def test_service_reports_conflict_on_repeat_disable() -> None:
    tool = _make_tool(tenant_id="tenant-a", status=ToolStatus.DISABLED)
    service, _ = _service([tool])

    with pytest.raises(ConflictError):
        await service.disable_tool(tenant_id="tenant-a", tool_id=tool.id)


@pytest.mark.asyncio
async def test_service_cannot_touch_other_tenant_tool() -> None:
    tool = _make_tool(tenant_id="tenant-b")
    service, _ = _service([tool])

    with pytest.raises(NotFoundError):
        await service.disable_tool(tenant_id="tenant-a", tool_id=tool.id)


# ──────────────────────────────────────────────
# 内置工具同步：不得撤销租户的上下线决定
# ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_bootstrap_sync_preserves_disabled_state() -> None:
    """租户下线内置工具后，同步必须沿用原行 ID 与 DISABLED 状态。"""
    from agentos.bootstrap.builtin_plugins import _ensure_tools_registered

    disabled = _make_tool(
        name="ops.list_events",
        tenant_id="__platform__",
        status=ToolStatus.DISABLED,
        origin=ToolOrigin.BUILTIN,
    )
    fake = _FakeTools([disabled])
    plugin_def = {
        "entry_endpoint": "inprocess://ops",
        # schema 与描述都变化，强制走「更新」分支而不是「已同步」短路
        "tools": [
            {
                "name": "ops.list_events",
                "description": "改过的新描述",
                "input_schema": {"type": "object", "properties": {"limit": {"type": "integer"}}},
            }
        ],
    }

    await _ensure_tools_registered(_FakeUow(fake), plugin_def, "1.0.0")  # type: ignore[arg-type]

    assert len(fake.saved) == 1
    saved = fake.saved[0]
    assert saved.id == disabled.id, "同步不得重建工具（会用新 UUID 覆盖下线决定）"
    assert saved.status == ToolStatus.DISABLED, "同步不得把租户的下线决定撤销"
    assert saved.origin == ToolOrigin.BUILTIN
    assert saved.description == "改过的新描述", "schema 与描述仍应同步"
    assert saved.schema.input_schema == plugin_def["tools"][0]["input_schema"]


@pytest.mark.asyncio
async def test_bootstrap_sync_creates_new_tool_as_active() -> None:
    from agentos.bootstrap.builtin_plugins import _ensure_tools_registered

    fake = _FakeTools([])
    plugin_def = {
        "entry_endpoint": "inprocess://ops",
        "tools": [
            {"name": "ops.new_tool", "description": "新工具", "input_schema": {"type": "object"}}
        ],
    }

    await _ensure_tools_registered(_FakeUow(fake), plugin_def, "1.0.0")  # type: ignore[arg-type]

    saved = fake.saved[0]
    assert saved.status == ToolStatus.ACTIVE
    assert saved.origin == ToolOrigin.BUILTIN
