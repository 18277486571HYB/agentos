"""内置可观测性工具：让 Agent 能读自己的事件流 / 任务 / 会话 / 运行记录。

设计约束：
- 只读：不提供写入、删除、重试类操作，排障不应有副作用。
- 租户隔离：租户取自执行器注入的受信任 ``ToolInvocationContext.tenant_id``，
  模型无法通过参数指定租户；查询前显式进入 ``tenant_scope``，保证分库模式
  下 UoW 路由到正确租户库。
- 查询实现与 MCP 端点共用 ``ObservabilityQueries``，两条入口返回同一口径的文本。

``set_uow_factory`` 由组装层（worker ``_build_tool_executor``）注入。
内置工具在模块导入时注册；未注入 UoW 工厂时调用会返回明确错误，而不是
让 ``None`` 炸在深处。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from agentos.application.observability_service import (
    OPS_HANDLERS,
    ObservabilityQueries,
    dispatch,
)
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

UowFactory = Callable[[], UnitOfWork]

_uow_factory: UowFactory | None = None

# 工具定义：既是内置插件的 manifest 来源，也是 MCP tools/list 的唯一来源。
OPS_TOOLS: list[dict[str, Any]] = [
    {
        "name": "ops.list_events",
        "description": (
            "查询当前租户的事件流（按发生时间倒序），用于排查 Agent 运行异常。"
            "可按会话、事件类型、时间窗口和关键词过滤。"
            "默认只返回事件 ID、类型、时间与 payload 长度，不返回正文；"
            "定位到某条事件后可用 ops.get_event 读取完整 payload。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "description": "会话 ID（UUID），可选"},
                "event_type": {
                    "type": "string",
                    "description": "事件类型，如 model_response、tool_call、task_failed，可选",
                },
                "since": {
                    "type": "string",
                    "description": (
                        "起始时间：ISO 8601、纯日期（2026-10-19）或相对窗口（15m / 2h / 3d）"
                    ),
                },
                "until": {
                    "type": "string",
                    "description": "结束时间：ISO 8601 或纯日期，可选",
                },
                "keyword": {
                    "type": "string",
                    "description": "在事件 payload 文本中做模糊匹配的关键词，如错误码或堆栈片段",
                },
                "include_payload": {
                    "type": "boolean",
                    "description": (
                        "是否附带 payload 预览（每条约 512 字符）。"
                        "默认 false；需要正文请优先用 ops.get_event 精确读取。"
                    ),
                },
                "limit": {
                    "type": "integer",
                    "description": "返回条数，默认 20，最大 50",
                },
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.get_event",
        "description": (
            "读取单条事件的完整 payload。先用 ops.list_events 拿到 event_id。"
            "payload 过长时按 max_chars 截断（默认 4000，最大 20000）。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "event_id": {"type": "string", "description": "事件 ID（UUID）"},
                "max_chars": {
                    "type": "integer",
                    "description": "payload 最大返回字符数，默认 4000",
                },
            },
            "required": ["event_id"],
        },
    },
    {
        "name": "ops.list_tasks",
        "description": (
            "查询当前租户的任务列表（按创建时间倒序），含状态与错误信息。"
            "默认不返回输入/输出预览，只给错误原因。"
            "排查「某个请求为什么失败」时优先用 status=failed。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "status": {
                    "type": "string",
                    "description": (
                        "任务状态：pending / running / completed / failed / cancelled，可选"
                    ),
                },
                "session_id": {"type": "string", "description": "会话 ID（UUID），可选"},
                "include_preview": {
                    "type": "boolean",
                    "description": "是否附带输入/输出预览（各约 200 字符），默认 false",
                },
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.list_failed_tasks",
        "description": (
            "查询最近的失败任务（status=failed，按创建时间倒序），"
            "直接返回错误信息，是排障的第一入口。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "since": {
                    "type": "string",
                    "description": "只看该时间之后创建的任务：ISO 8601 或相对窗口（2h / 1d），可选",
                },
                "include_preview": {
                    "type": "boolean",
                    "description": "是否附带输入/输出预览（各约 200 字符），默认 false",
                },
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.list_sessions",
        "description": "查询当前租户的会话列表（按创建时间倒序），含状态、标题与创建者。",
        "input_schema": {
            "type": "object",
            "properties": {
                "status": {"type": "string", "description": "会话状态，可选"},
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.list_runs",
        "description": (
            "查询当前租户的 AgentRun 记录（按创建时间倒序），含状态与 metadata，"
            "用于观察一次 Agent 执行的模型/上下文配置。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "status": {"type": "string", "description": "运行状态，可选"},
                "session_id": {"type": "string", "description": "会话 ID（UUID），可选"},
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.get_usage_summary",
        "description": (
            "查询当前租户在时间窗口内的用量总账：输入/输出 token、工具调用次数、"
            "已确认费用（微美元）以及按模型倒序的明细。"
            "费用只累加已由成本对账确认的调用；未取到费用的调用会单独计数。"
            "默认统计最近 24 小时。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "since": {
                    "type": "string",
                    "description": (
                        "统计起点：ISO 8601、纯日期或相对窗口（2h / 1d / 7d），"
                        "默认最近 24 小时"
                    ),
                },
                "model_limit": {
                    "type": "integer",
                    "description": "按模型明细的返回条数，默认 10，最大 20",
                },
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
            "可观测性工具未装配 UoW 工厂：请确认 worker 启动时调用了 ops_tools.set_uow_factory()"
        )
    return _uow_factory


async def _run(name: str, args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """在受信任租户作用域内执行一次查询工具。

    作用域与 UoW 工厂都在调用时取，不在导入时固化：worker 与 API 的装配顺序
    不同，且测试需要替换工厂。
    """
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    queries = ObservabilityQueries(uow_factory=_factory(), scope_factory=tenant_scope)
    return await dispatch(queries, name, args, tenant_id=ctx.tenant_id)


@register_tool("ops.list_events")
async def ops_list_events(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户事件流（payload 预览）。"""
    return await _run("ops.list_events", args, ctx)


@register_tool("ops.get_event")
async def ops_get_event(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """读取单条事件完整 payload。"""
    return await _run("ops.get_event", args, ctx)


@register_tool("ops.list_tasks")
async def ops_list_tasks(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户任务列表。"""
    return await _run("ops.list_tasks", args, ctx)


@register_tool("ops.list_failed_tasks")
async def ops_list_failed_tasks(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询最近失败任务。"""
    return await _run("ops.list_failed_tasks", args, ctx)


@register_tool("ops.list_sessions")
async def ops_list_sessions(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户会话列表。"""
    return await _run("ops.list_sessions", args, ctx)


@register_tool("ops.list_runs")
async def ops_list_runs(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户 AgentRun 记录。"""
    return await _run("ops.list_runs", args, ctx)


@register_tool("ops.get_usage_summary")
async def ops_get_usage_summary(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户用量与费用汇总。"""
    return await _run("ops.get_usage_summary", args, ctx)


__all__ = ["OPS_HANDLERS", "OPS_TOOLS", "set_uow_factory"]
