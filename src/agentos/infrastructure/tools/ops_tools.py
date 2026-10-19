"""内置可观测性工具：让 Agent 能读自己的事件流 / 任务 / 会话 / 运行记录。

设计约束：
- 只读：不提供写入、删除、重试类操作，排障不应有副作用。
- 租户隔离：租户取自执行器注入的受信任 ``ToolInvocationContext.tenant_id``，
  模型无法通过参数指定租户；查询前显式进入 ``tenant_scope``，保证分库模式
  下 UoW 路由到正确租户库。
- 与 MCP 共用 ``OPS_TOOLS`` 定义与 ``observability_queries`` 格式化，
  两条入口返回同一口径的文本。

``set_uow_factory`` 由组装层（worker ``_build_tool_executor``）注入。
内置工具在模块导入时注册；未注入 UoW 工厂时调用会返回明确错误，而不是
让 ``None`` 炸在深处。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

from agentos.application.observability_queries import (
    clamp_limit,
    clamp_offset,
    clamp_payload_chars,
    format_event_detail,
    format_events_page,
    format_runs_page,
    format_sessions_page,
    format_tasks_page,
    format_time,
    parse_time_bound,
)
from agentos.domain.admin_view import AdminPageView, AdminTaskSummary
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
            "可按会话、事件类型、时间窗口和关键词过滤；"
            "返回事件 ID、类型、时间与 payload 预览。"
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
            "查询当前租户的任务列表（按创建时间倒序），含状态、输入/输出预览与错误信息。"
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
                "limit": {"type": "integer", "description": "返回条数，默认 20，最大 50"},
                "offset": {"type": "integer", "description": "分页偏移，默认 0"},
            },
        },
    },
    {
        "name": "ops.list_failed_tasks",
        "description": (
            "查询最近的失败任务（status=failed，按创建时间倒序），"
            "直接返回错误信息与输入输出预览，是排障的第一入口。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "since": {
                    "type": "string",
                    "description": "只看该时间之后创建的任务：ISO 8601 或相对窗口（2h / 1d），可选",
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


def _parse_uuid(raw: Any) -> uuid.UUID | None:
    """解析可选 UUID 参数；空值返回 None，非法值也返回 None 由调用方提示。"""
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return uuid.UUID(str(raw).strip())
    except ValueError:
        return None


def _invalid_uuid(field: str, raw: Any) -> str:
    return (
        f"参数 {field} 不是合法的 UUID：{raw!r}。"
        "可先调用 ops.list_sessions 或 ops.list_tasks 获取有效 ID。"
    )


def _optional_str(raw: Any) -> str | None:
    """可选的字符串过滤条件：空白视为未传。"""
    if raw is None:
        return None
    text = str(raw).strip()
    return text or None


@register_tool("ops.list_events")
async def ops_list_events(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户事件流（payload 预览）。"""
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    session_id = _parse_uuid(args.get("session_id"))
    if args.get("session_id") and session_id is None:
        return _invalid_uuid("session_id", args.get("session_id"))
    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            page = await u.admin_queries.list_events(
                tenant_id=ctx.tenant_id,
                session_id=session_id,
                event_type=_optional_str(args.get("event_type")),
                since=parse_time_bound(args.get("since")),
                until=parse_time_bound(args.get("until")),
                q=_optional_str(args.get("keyword")),
                limit=limit,
                offset=offset,
            )
    return format_events_page(page, offset=offset)


@register_tool("ops.get_event")
async def ops_get_event(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """读取单条事件完整 payload。"""
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    event_id = _parse_uuid(args.get("event_id"))
    if event_id is None:
        return _invalid_uuid("event_id", args.get("event_id"))
    max_chars = clamp_payload_chars(args.get("max_chars"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            event = await u.events.get_by_id(event_id, ctx.tenant_id)
    if event is None:
        return (
            f"事件不存在：event_id={event_id}（租户 {ctx.tenant_id}）。请确认 ID 与租户是否正确。"
        )
    return format_event_detail(event, max_chars=max_chars)


@register_tool("ops.list_tasks")
async def ops_list_tasks(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户任务列表。"""
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    session_id = _parse_uuid(args.get("session_id"))
    if args.get("session_id") and session_id is None:
        return _invalid_uuid("session_id", args.get("session_id"))
    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            page = await u.admin_queries.list_tasks(
                tenant_id=ctx.tenant_id,
                status=_optional_str(args.get("status")),
                session_id=session_id,
                limit=limit,
                offset=offset,
            )
    return format_tasks_page(page, offset=offset)


@register_tool("ops.list_failed_tasks")
async def ops_list_failed_tasks(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询最近失败任务。

    管理查询端口不支持按创建时间下限过滤，这里先取一页失败任务再按 since
    过滤；失败任务本就稀少，一页足够覆盖常见排障窗口。
    """
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    since = parse_time_bound(args.get("since"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            page = await u.admin_queries.list_tasks(
                tenant_id=ctx.tenant_id,
                status="failed",
                limit=limit,
                offset=offset,
            )
    if since is None:
        return format_tasks_page(page, offset=offset)
    filtered = AdminPageView[AdminTaskSummary](
        items=[item for item in page.items if item.created_at >= since],
        total=page.total,
    )
    if not filtered.items:
        return (
            f"自 {format_time(since)} 起没有新的失败任务（该窗口外共 {page.total} 条失败任务）。"
            "\n提示：去掉 since 参数可查看全部失败任务。"
        )
    return format_tasks_page(filtered, offset=offset)


@register_tool("ops.list_sessions")
async def ops_list_sessions(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户会话列表。"""
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            page = await u.admin_queries.list_sessions(
                tenant_id=ctx.tenant_id,
                status=_optional_str(args.get("status")),
                limit=limit,
                offset=offset,
            )
    return format_sessions_page(page, offset=offset)


@register_tool("ops.list_runs")
async def ops_list_runs(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """查询租户 AgentRun 记录。"""
    from agentos.infrastructure.postgres.tenant_context import tenant_scope

    session_id = _parse_uuid(args.get("session_id"))
    if args.get("session_id") and session_id is None:
        return _invalid_uuid("session_id", args.get("session_id"))
    limit = clamp_limit(args.get("limit"))
    offset = clamp_offset(args.get("offset"))
    with tenant_scope(ctx.tenant_id):
        uow = _factory()()
        async with uow as u:
            page = await u.admin_queries.list_runs(
                tenant_id=ctx.tenant_id,
                status=_optional_str(args.get("status")),
                session_id=session_id,
                limit=limit,
                offset=offset,
            )
    return format_runs_page(page, offset=offset)


__all__ = ["OPS_TOOLS", "set_uow_factory"]
