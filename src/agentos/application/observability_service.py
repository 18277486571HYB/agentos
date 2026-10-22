"""可观测性只读查询服务：两个入口（内置工具 / MCP）共用的用例实现。

职责：
- 接收已认证的租户标识与原始参数，规范化后在租户作用域内查询，返回渲染文本。
- 不感知 HTTP、MCP 或工具执行器；``scope_factory`` 由调用方注入
  （内置工具与 MCP 都传 ``tenant_scope``），避免应用层直接依赖基础设施。

为什么共用：工具路径与 MCP 路径若各写一份查询编排，分页默认值、UUID 校验
和 since 过滤的语义会漂移，同一个问题在两条入口得到不同答案。
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime, timedelta
from typing import Any

from agentos.application.observability_queries import (
    clamp_limit,
    clamp_model_limit,
    clamp_offset,
    clamp_payload_chars,
    format_event_detail,
    format_events_page,
    format_runs_page,
    format_sessions_page,
    format_tasks_page,
    format_time,
    format_usage_summary,
    parse_time_bound,
)
from agentos.domain.admin_view import AdminPageView, AdminTaskSummary
from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], UnitOfWork]
ScopeFactory = Callable[[str], AbstractContextManager[None]]


def _optional_str(raw: Any) -> str | None:
    """可选字符串过滤条件：空白视为未传。"""
    if raw is None:
        return None
    text = str(raw).strip()
    return text or None


def _optional_uuid(raw: Any) -> uuid.UUID | None:
    text = _optional_str(raw)
    if text is None:
        return None
    try:
        return uuid.UUID(text)
    except ValueError:
        return None


def _optional_bool(raw: Any) -> bool:
    """可选开关：只把明确的真值视为开启，其余（含字符串 "false"）都是关闭。"""
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    if isinstance(raw, (int, float)):
        return raw != 0
    return False


def _uuid_error(field: str, raw: Any) -> str:
    return (
        f"参数 {field} 不是合法的 UUID：{raw!r}。"
        "可先调用 ops.list_sessions 或 ops.list_tasks 获取有效 ID。"
    )


class ObservabilityQueries:
    """只读排障查询；每次调用独立开事务、不提交。"""

    def __init__(self, *, uow_factory: UowFactory, scope_factory: ScopeFactory) -> None:
        self._uow_factory = uow_factory
        self._scope = scope_factory

    async def list_events(self, tenant_id: str, args: dict[str, Any]) -> str:
        raw_session = args.get("session_id")
        session_id = _optional_uuid(raw_session)
        if raw_session and session_id is None:
            return _uuid_error("session_id", raw_session)
        limit = clamp_limit(args.get("limit"))
        offset = clamp_offset(args.get("offset"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                page = await uow.admin_queries.list_events(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    event_type=_optional_str(args.get("event_type")),
                    since=parse_time_bound(args.get("since")),
                    until=parse_time_bound(args.get("until")),
                    q=_optional_str(args.get("keyword")),
                    limit=limit,
                    offset=offset,
                )
        return format_events_page(
            page, offset=offset, include_payload=_optional_bool(args.get("include_payload"))
        )

    async def get_event(self, tenant_id: str, args: dict[str, Any]) -> str:
        raw_event = args.get("event_id")
        event_id = _optional_uuid(raw_event)
        if event_id is None:
            return _uuid_error("event_id", raw_event)
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                event = await uow.events.get_by_id(event_id, tenant_id)
        if event is None:
            return (
                f"事件不存在：event_id={event_id}（租户 {tenant_id}）。请确认 ID 与租户是否正确。"
            )
        return format_event_detail(event, max_chars=clamp_payload_chars(args.get("max_chars")))

    async def list_tasks(self, tenant_id: str, args: dict[str, Any]) -> str:
        raw_session = args.get("session_id")
        session_id = _optional_uuid(raw_session)
        if raw_session and session_id is None:
            return _uuid_error("session_id", raw_session)
        limit = clamp_limit(args.get("limit"))
        offset = clamp_offset(args.get("offset"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                page = await uow.admin_queries.list_tasks(
                    tenant_id=tenant_id,
                    status=_optional_str(args.get("status")),
                    session_id=session_id,
                    limit=limit,
                    offset=offset,
                )
        return format_tasks_page(
            page, offset=offset, include_preview=_optional_bool(args.get("include_preview"))
        )

    async def list_failed_tasks(self, tenant_id: str, args: dict[str, Any]) -> str:
        limit = clamp_limit(args.get("limit"))
        offset = clamp_offset(args.get("offset"))
        include_preview = _optional_bool(args.get("include_preview"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                page = await uow.admin_queries.list_tasks(
                    tenant_id=tenant_id,
                    status="failed",
                    limit=limit,
                    offset=offset,
                )
        since = parse_time_bound(args.get("since"))
        if since is None:
            return format_tasks_page(page, offset=offset, include_preview=include_preview)
        # 管理查询端口不支持下限时间参数；失败任务量小，取一页后本地过滤足够。
        filtered = AdminPageView[AdminTaskSummary](
            items=[item for item in page.items if item.created_at >= since],
            total=page.total,
        )
        if not filtered.items:
            return (
                f"自 {format_time(since)} 起没有新的失败任务"
                f"（该窗口外共 {page.total} 条失败任务）。"
                "\n提示：去掉 since 参数可查看全部失败任务。"
            )
        return format_tasks_page(filtered, offset=offset, include_preview=include_preview)

    async def list_sessions(self, tenant_id: str, args: dict[str, Any]) -> str:
        limit = clamp_limit(args.get("limit"))
        offset = clamp_offset(args.get("offset"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                page = await uow.admin_queries.list_sessions(
                    tenant_id=tenant_id,
                    status=_optional_str(args.get("status")),
                    limit=limit,
                    offset=offset,
                )
        return format_sessions_page(page, offset=offset)

    async def list_runs(self, tenant_id: str, args: dict[str, Any]) -> str:
        raw_session = args.get("session_id")
        session_id = _optional_uuid(raw_session)
        if raw_session and session_id is None:
            return _uuid_error("session_id", raw_session)
        limit = clamp_limit(args.get("limit"))
        offset = clamp_offset(args.get("offset"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                page = await uow.admin_queries.list_runs(
                    tenant_id=tenant_id,
                    status=_optional_str(args.get("status")),
                    session_id=session_id,
                    limit=limit,
                    offset=offset,
                )
        return format_runs_page(page, offset=offset)

    async def get_usage_summary(self, tenant_id: str, args: dict[str, Any]) -> str:
        """租户用量总账：token、工具调用、已确认费用与按模型明细。

        ``since`` 缺省为最近 24 小时；无法解析的相对/绝对时间同样回落 24h，
        因为「汇总最近一天」是最常见的意图，报错反而不如给一个明确窗口。
        """
        since = parse_time_bound(args.get("since"))
        if since is None:
            since = datetime.now(UTC) - timedelta(hours=24)
        model_limit = clamp_model_limit(args.get("model_limit"))
        with self._scope(tenant_id):
            async with self._uow_factory() as uow:
                summary = await uow.usage.summarize_usage(
                    tenant_id, since=since, model_limit=model_limit
                )
        return format_usage_summary(summary)


# 工具名 → 处理方法名。内置工具与 MCP 都按这个名字分派。
OPS_HANDLERS = {
    "ops.list_events": "list_events",
    "ops.get_event": "get_event",
    "ops.list_tasks": "list_tasks",
    "ops.list_failed_tasks": "list_failed_tasks",
    "ops.list_sessions": "list_sessions",
    "ops.list_runs": "list_runs",
    "ops.get_usage_summary": "get_usage_summary",
}


async def dispatch(
    queries: ObservabilityQueries, name: str, args: dict[str, Any], *, tenant_id: str
) -> str:
    """按工具名分派到具体查询；未知工具返回可读错误而非抛异常。"""
    handler_name = OPS_HANDLERS.get(name)
    if handler_name is None:
        return f"未知工具：{name}。可用工具：{', '.join(OPS_HANDLERS)}"
    handler: Callable[[str, dict[str, Any]], Awaitable[str]] = getattr(queries, handler_name)
    return await handler(tenant_id, args)
