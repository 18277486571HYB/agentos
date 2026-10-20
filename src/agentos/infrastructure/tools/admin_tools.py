"""内置插件与工具清单的只读查询工具：让 Agent 能回答「装了哪些插件、有哪些工具」。

设计约束：
- **只读**：不提供上传、安装、卸载、上下线。写操作需要管理员身份与
  PolicyEngine 校验，开放给模型等于给它一条改平台配置的通道。
- **租户隔离**：租户取自执行器注入的受信任 ``ToolInvocationContext.tenant_id``，
  模型无法通过参数指定其它租户；查询前显式进入 ``tenant_scope``，分库模式下
  UoW 才能路由到正确的租户库。
- **复用应用服务**：查询走 ``PluginService`` / ``ToolRegistryService``，与管理端
  HTTP 接口同一套过滤口径，避免 agent 与界面看到不同答案。

``set_uow_factory`` 由组装层（worker ``_build_tool_executor``）注入；未注入时
调用返回明确错误，而不是让 ``None`` 炸在深处。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agentos.application.observability_queries import clamp_limit, clamp_offset
from agentos.application.plugin_service import PluginService
from agentos.application.tool_registry_service import ToolRegistryService
from agentos.domain.plugin import Plugin, PluginStatus
from agentos.domain.ports import UnitOfWork
from agentos.domain.tool import Tool, ToolOrigin, ToolStatus
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

UowFactory = Callable[[], UnitOfWork]

_uow_factory: UowFactory | None = None

# 描述截断：插件/工具描述可能很长，列表里只给判定所需的信息。
_DESCRIPTION_CHARS = 240

ADMIN_TOOLS: list[dict[str, Any]] = [
    {
        "name": "admin.list_plugins",
        "description": (
            "查询当前租户可见的插件（含平台内置插件），返回插件标识、版本、状态与"
            "包含的工具数量。回答「装了哪些插件」「某个插件里有哪些工具」时使用；"
            "需要工具细节时再用 admin.list_tools 按插件下钻。只读，不会修改任何配置。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "status": {
                    "type": "string",
                    "description": (
                        "插件状态过滤：active / installed / deprecated / disabled，可选"
                    ),
                },
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "admin.list_tools",
        "description": (
            "查询当前租户可见的工具（含平台内置工具），可只查某个插件声明安装的工具。"
            "返回工具名、来源、有效状态与风险等级。判断「某个工具是否可用」或"
            "「某个插件包含哪些工具」时使用。只读，不会上线或下线任何工具。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "plugin": {
                    "type": "string",
                    "description": (
                        "插件 manifest_name（如 com.chatmov.builtin.document），"
                        "只返回该插件声明的工具，可选"
                    ),
                },
                "origin": {
                    "type": "string",
                    "description": "工具来源：builtin（随代码发布）/ external（插件声明），可选",
                },
                "status": {
                    "type": "string",
                    "description": "有效状态过滤：active / disabled，可选",
                },
                "q": {
                    "type": "string",
                    "description": "关键字，匹配工具名、展示名与描述（不区分大小写），可选",
                },
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
]


def set_uow_factory(factory: UowFactory | None) -> None:
    """注入（或清除）UoW 工厂；重复调用以最后一次为准。"""
    global _uow_factory
    _uow_factory = factory


def _factory() -> UowFactory:
    if _uow_factory is None:
        raise RuntimeError(
            "管理域查询工具未装配 UoW 工厂：请确认 worker 启动时调用了 "
            "admin_tools.set_uow_factory()"
        )
    return _uow_factory


def _truncate(text: str, limit: int = _DESCRIPTION_CHARS) -> str:
    """单行化并截断：工具结果里不保留换行，避免列表被长描述挤散。"""
    flat = " ".join(text.split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _page_footer(*, shown: int, total: int, offset: int) -> str:
    """分页尾注：还有下一页时明确告诉模型用什么 offset 继续。"""
    consumed = offset + shown
    if consumed >= total:
        return ""
    return f"\n共 {total} 条，已返回第 {offset + 1}-{consumed} 条；下一页用 offset={consumed}。"


def _enum_or_none(enum: type[Any], raw: Any) -> Any:
    """枚举过滤值：非法值视为未传，而不是让整次查询失败。"""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        return enum(text)
    except ValueError:
        return None


def _format_plugins(plugins: list[Plugin], *, offset: int, total: int) -> str:
    if not plugins:
        return "当前租户没有可见的插件。"
    lines = [f"插件 {len(plugins)} 个（共 {total} 个）："]
    for index, plugin in enumerate(plugins, start=1):
        kind = "内置" if plugin.tenant_id == "__platform__" else "租户"
        lines.append(
            f"[{index}] {plugin.manifest.name} {plugin.manifest.display_name} "
            f"v{plugin.manifest.version} status={plugin.status.value} "
            f"工具={len(plugin.manifest.tools)} 归属={kind}"
        )
        description = _truncate(plugin.manifest.description)
        if description:
            lines.append(f"    {description}")
        if plugin.manifest.tools:
            lines.append(f"    工具：{', '.join(plugin.manifest.tools)}")
    return "\n".join(lines) + _page_footer(shown=len(plugins), total=total, offset=offset)


def _format_tools(tools: list[Tool], *, offset: int, total: int) -> str:
    if not tools:
        return "没有匹配的工具。"
    lines = [f"工具 {len(tools)} 个（共 {total} 个）："]
    for index, tool in enumerate(tools, start=1):
        lines.append(
            f"[{index}] {tool.name} {tool.display_name} "
            f"origin={tool.origin.value} status={tool.status.value} "
            f"risk={tool.risk_level.value} v{tool.version}"
        )
        description = _truncate(tool.description)
        if description:
            lines.append(f"    {description}")
    return "\n".join(lines) + _page_footer(shown=len(tools), total=total, offset=offset)


async def _run_plugins(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    status = _enum_or_none(PluginStatus, args.get("status"))
    with tenant_scope(ctx.tenant_id):
        service = PluginService(uow_factory=_factory())
        # PluginRepository 没有分页接口：插件是平台级安装包，量级是个位数到几十，
        # 取全量再在内存里切片，比为此扩一个只有 agent 用的端口更划算。
        plugins = await service.list_plugins(tenant_id=ctx.tenant_id, status=status)
    return _format_plugins(
        plugins[offset : offset + limit], offset=offset, total=len(plugins)
    )


async def _run_tools(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    plugin = str(args.get("plugin") or "").strip() or None
    query = str(args.get("q") or "").strip() or None
    with tenant_scope(ctx.tenant_id):
        service = ToolRegistryService(uow_factory=_factory())
        page = await service.list_tools(
            tenant_id=ctx.tenant_id,
            origin=_enum_or_none(ToolOrigin, args.get("origin")),
            status=_enum_or_none(ToolStatus, args.get("status")),
            query=query,
            plugin=plugin,
            limit=limit,
            offset=offset,
        )
    return _format_tools(page.items, offset=offset, total=page.total)


@register_tool("admin.list_plugins")
async def admin_list_plugins(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户可见插件（只读）。"""
    return await _run_plugins(args, ctx)


@register_tool("admin.list_tools")
async def admin_list_tools(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户可见工具（只读）。"""
    return await _run_tools(args, ctx)


__all__ = ["ADMIN_TOOLS", "set_uow_factory"]
