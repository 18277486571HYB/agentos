"""平台管理域 HTTP 路由：数据监控摘要、运行监控列表、事件/日志查询。

路由：
  GET /v1/admin/metrics-summary        数据监控摘要（跨租户全局）
  GET /v1/admin/sessions               会话列表（需 X-AgentOS-Tenant）
  GET /v1/admin/tasks                  任务列表（需 X-AgentOS-Tenant）
  GET /v1/admin/runs                   AgentRun 列表（需 X-AgentOS-Tenant）
  GET /v1/admin/events                 事件列表（需 X-AgentOS-Tenant）
  GET /v1/admin/events/{event_id}      事件详情（需 X-AgentOS-Tenant）

规则：
- 仅平台管理员可访问；需要租户上下文的端点必须携带 X-AgentOS-Tenant 头。
- 查询走租户库（UoW 池路由 + RLS）：require_platform_principal 已按头值
  bind_tenant，事务自动注入 app.tenant_id，行级安全天然成立。
- 路由只做参数校验与 DTO 转换；分页统一 limit/offset，响应统一 items/total。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import datetime
from typing import Annotated, Any, cast

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.domain.admin_view import (
    AdminEventSummary,
    AdminPageView,
    AdminRunSummary,
    AdminSessionSummary,
    AdminTaskSummary,
    EventToolDetail,
    EventUsageFacts,
)
from agentos.interface.platform_auth import require_platform_principal, require_platform_tenant
from agentos.interface.routes.usage import QuotaResponse, UsageSummaryResponse
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1/admin", tags=["平台管理"])

# 分页上限：防止单请求拖全表；默认值与契约一致（sessions/tasks/runs 50，events 100）。
_LIMIT_MAX = 200

PlatformPrincipalDep = Annotated[Principal, Depends(require_platform_principal)]
PlatformTenantDep = Annotated[str, Depends(require_platform_tenant)]


# ---------------------------------------------------------------------------
# DTO
# ---------------------------------------------------------------------------


class _AdminSessionItem(BaseModel):
    id: uuid.UUID = Field(..., description="Session 唯一标识")
    user_id: str = Field(..., description="创建者用户标识")
    title: str = Field(..., description="会话标题")
    status: str = Field(..., description="当前状态")
    created_at: datetime = Field(..., description="创建时间（UTC）")
    updated_at: datetime = Field(..., description="最后更新时间（UTC）")


class _AdminTaskItem(BaseModel):
    id: uuid.UUID = Field(..., description="Task 唯一标识")
    session_id: uuid.UUID = Field(..., description="所属 Session 标识")
    agent_run_id: uuid.UUID | None = Field(None, description="关联的 AgentRun 标识")
    status: str = Field(..., description="当前状态")
    input_preview: str | None = Field(None, description="输入消息截断预览（≤200 字符）")
    output_preview: str | None = Field(None, description="输出消息截断预览（≤200 字符）")
    error_message: str | None = Field(None, description="失败原因，无错误时为 null")
    created_at: datetime = Field(..., description="创建时间（UTC）")
    updated_at: datetime = Field(..., description="最后更新时间（UTC）")
    finished_at: datetime | None = Field(None, description="终态时间（UTC），非终态时为 null")


class _AdminRunItem(BaseModel):
    id: uuid.UUID = Field(..., description="AgentRun 唯一标识")
    agent_id: str = Field(..., description="执行的 Agent 标识符")
    status: str = Field(..., description="当前状态")
    metadata: dict[str, Any] = Field(default_factory=dict, description="附加元数据")
    created_at: datetime = Field(..., description="创建时间（UTC）")
    updated_at: datetime = Field(..., description="最后更新时间（UTC）")
    finished_at: datetime | None = Field(None, description="终态时间（UTC），非终态时为 null")


class _EventUsage(BaseModel):
    """事件里可直读的用量事实；没有计量信息的普通事件为 null。"""

    cost_micro_usd: int | None = Field(
        None, description="本条调用的权威费用（微美元），未知时为 null"
    )
    cost_status: str | None = Field(None, description="费用状态：pending / final / unresolved")
    input_tokens: int | None = Field(None, description="输入 token 数")
    output_tokens: int | None = Field(None, description="输出 token 数")
    total_tokens: int | None = Field(None, description="token 总数")
    model_id: str | None = Field(None, description="模型标识")
    tool_name: str | None = Field(None, description="工具名（工具事件）")
    tool_status: str | None = Field(None, description="工具最终状态或错误类型")
    operation_id: str | None = Field(None, description="工具执行的 operation_id")
    request_id: str | None = Field(None, description="New API 请求 ID")


class _EventToolCall(BaseModel):
    """模型这一轮发起的一次工具调用。"""

    call_id: str | None = Field(None, description="模型给出的 tool_call.id")
    name: str | None = Field(None, description="工具名")
    arguments: str | None = Field(None, description="调用参数（JSON 文本原样）")


class _EventTool(BaseModel):
    """工具执行细节：这一轮调用了什么、传了什么、返回了什么。"""

    calls: list[_EventToolCall] = Field(
        default_factory=list, description="本事件发起的工具调用（参数在 model_response 里）"
    )
    name: str | None = Field(None, description="工具名（tool_result / tool_error）")
    call_id: str | None = Field(None, description="对应的 tool_call.id")
    call_index: int | None = Field(None, description="同一轮内的调用序号")
    call_ordinal: int | None = Field(
        None, description="该工具在本次请求内的第几次调用（从 1 开始）"
    )
    output: str | None = Field(None, description="工具返回内容（截断至 800 字符）")
    error: str | None = Field(None, description="工具错误类型或原因")
    operation_id: str | None = Field(None, description="工具执行的 operation_id")
    status: str | None = Field(None, description="执行状态：success / error / unknown")


class _EventToolStat(BaseModel):
    """本次请求里某个工具被调用了多少次。"""

    name: str = Field(..., description="工具名")
    calls: int = Field(..., description="调用次数")
    success: int = Field(0, description="成功次数")
    failed: int = Field(0, description="失败次数")
    unknown: int = Field(0, description="结果未知次数")


class _AdminEventItem(BaseModel):
    id: uuid.UUID = Field(..., description="事件唯一标识")
    session_id: uuid.UUID = Field(..., description="所属 Session 标识")
    task_id: uuid.UUID | None = Field(None, description="所属 Task 标识（请求粒度）")
    sequence: int = Field(..., description="Session 内单调递增序号")
    type: str = Field(..., description="事件类型")
    occurred_at: datetime = Field(..., description="发生时间（UTC）")
    payload_preview: str = Field(..., description="payload 文本截断预览（≤512 字符）")
    payload_size: int = Field(0, description="payload 全文字符数")
    task_status: str | None = Field(
        None, description="所属 Task 的最终状态（pending/running/completed/failed/…）"
    )
    task_error: str | None = Field(None, description="Task 失败原因")
    usage: _EventUsage | None = Field(None, description="该事件的用量事实（无计量时为 null）")
    tool: _EventTool | None = Field(None, description="该事件的工具执行细节（无工具信息时为 null）")


class _AdminEventDetail(BaseModel):
    id: uuid.UUID
    session_id: uuid.UUID
    task_id: uuid.UUID | None = None
    sequence: int
    type: str
    occurred_at: datetime
    payload: dict[str, Any] = Field(..., description="事件原始 payload（JSON 原样）")
    task_status: str | None = None
    task_error: str | None = None
    usage: _EventUsage | None = Field(None, description="该事件的用量事实（无计量时为 null）")
    tool: _EventTool | None = Field(None, description="该事件的工具执行细节（无工具信息时为 null）")
    task_tools: list[_EventToolStat] = Field(
        default_factory=list,
        description="本次请求（同一 task）里每个工具各被调用了多少次",
    )
    task_tool_total: int = Field(0, description="本次请求的工具调用总次数")


class _SessionPage(BaseModel):
    items: list[_AdminSessionItem]
    total: int


class _TaskPage(BaseModel):
    items: list[_AdminTaskItem]
    total: int


class _RunPage(BaseModel):
    items: list[_AdminRunItem]
    total: int


class _EventPage(BaseModel):
    items: list[_AdminEventItem]
    total: int


class _MetricsSummary(BaseModel):
    outbox_pending: int
    outbox_failed: int
    tasks_by_status: dict[str, int]
    cost_pending_reconciliation: int
    cost_unresolved_total: int
    tokens_24h: dict[str, int]
    cost_micro_usd_24h: int


def _event_usage_dto(facts: EventUsageFacts | None) -> _EventUsage | None:
    if facts is None:
        return None
    return _EventUsage(
        cost_micro_usd=facts.cost_micro_usd,
        cost_status=facts.cost_status,
        input_tokens=facts.input_tokens,
        output_tokens=facts.output_tokens,
        total_tokens=facts.total_tokens,
        model_id=facts.model_id,
        tool_name=facts.tool_name,
        tool_status=facts.tool_status,
        operation_id=facts.operation_id,
        request_id=facts.request_id,
    )


def _event_tool_dto(detail: EventToolDetail | None) -> _EventTool | None:
    if detail is None:
        return None
    return _EventTool(
        calls=[
            _EventToolCall(call_id=call.call_id, name=call.name, arguments=call.arguments)
            for call in detail.calls
        ],
        name=detail.name,
        call_id=detail.call_id,
        call_index=detail.call_index,
        call_ordinal=detail.call_ordinal,
        output=detail.output,
        error=detail.error,
        operation_id=detail.operation_id,
        status=detail.status,
    )


def _tool_from_payload(payload: dict[str, Any], event_type: str) -> _EventTool | None:
    """详情端点按列表同一口径从原始 payload 组装工具细节。"""

    def _str(key: str) -> str | None:
        value = payload.get(key)
        return value if isinstance(value, str) and value else None

    calls: list[_EventToolCall] = []
    raw_calls = payload.get("tool_calls")
    if isinstance(raw_calls, list):
        for item in raw_calls:
            if not isinstance(item, dict):
                continue
            calls.append(
                _EventToolCall(
                    call_id=_as_str(item.get("id")),
                    name=_as_str(item.get("name")),
                    arguments=_as_str(item.get("arguments_json")),
                )
            )

    call_index = payload.get("tool_call_index")
    if isinstance(call_index, bool) or not isinstance(call_index, int):
        call_index = None

    output = _str("output")
    if output is not None and len(output) > 800:
        output = output[:800]

    # 与列表 SQL 同一口径：tool_result = 成功；tool_error = 失败/未知，用错误类型兜底。
    if event_type == "tool_result":
        status = "success"
    elif event_type == "tool_error":
        status = _str("status") or _str("error") or "error"
    else:
        status = None

    is_tool_event = event_type in ("tool_error", "tool_result")
    detail = _EventTool(
        calls=calls,
        name=_str("tool_name"),
        call_id=_str("tool_call_id"),
        call_index=call_index,
        output=output,
        error=_str("error") if is_tool_event else None,
        operation_id=_str("operation_id"),
        status=status,
    )
    if (
        not detail.calls
        and detail.name is None
        and detail.call_id is None
        and detail.call_index is None
        and detail.output is None
        and detail.error is None
        and detail.operation_id is None
        and detail.status is None
    ):
        return None
    return detail


def _as_str(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _usage_from_payload(payload: dict[str, Any], event_type: str) -> _EventUsage | None:
    """事件详情没有走列表 SQL，这里按同一口径从原始 payload 取值。

    只读既有字段，不推断价格：``cost_micro_usd`` 缺失或非数字时保持 None。
    ``tool_status`` 只对工具事件生效——任务事件的 ``error`` 是失败原因，
    不是工具执行状态，混用会让日志看起来像工具失败。
    """

    def _int(key: str) -> int | None:
        value = payload.get(key)
        if isinstance(value, bool):
            return None
        if isinstance(value, int):
            return value
        return None

    def _str(key: str) -> str | None:
        value = payload.get(key)
        return value if isinstance(value, str) and value else None

    usage = _EventUsage(
        cost_micro_usd=_int("cost_micro_usd"),
        cost_status=_str("cost_status"),
        input_tokens=_int("input_tokens"),
        output_tokens=_int("output_tokens"),
        total_tokens=_int("total_tokens"),
        model_id=_str("model_id"),
        tool_name=_str("tool_name"),
        tool_status=(_str("status") or _str("error"))
        if event_type in ("tool_error", "tool_result")
        else None,
        operation_id=_str("operation_id"),
        request_id=_str("new_api_request_id"),
    )
    if all(
        getattr(usage, field) is None
        for field in (
            "cost_micro_usd",
            "cost_status",
            "input_tokens",
            "output_tokens",
            "total_tokens",
            "model_id",
            "tool_name",
            "tool_status",
            "operation_id",
            "request_id",
        )
    ):
        return None
    return usage


# ---------------------------------------------------------------------------
# 服务获取
# ---------------------------------------------------------------------------


def _get_uow_factory(request: Request) -> Callable[[], Any]:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return cast(Callable[[], Any], uow_factory)


# ---------------------------------------------------------------------------
# 数据监控摘要
# ---------------------------------------------------------------------------


@router.get(
    "/metrics-summary",
    summary="数据监控摘要",
    description=(
        "平台管理员专用。跨租户全局聚合的业务快照：Outbox 积压/失败、Task 状态分布、"
        "成本对账 pending/unresolved、近 24 小时 token 与费用（微美元）。\n\n"
        "数据源与 `GET /metrics` 业务投影段相同（分库部署下逐租户库求和）；"
        "与 /metrics 不同，本端点需要认证与平台管理员权限。"
    ),
    response_model=_MetricsSummary,
)
async def metrics_summary(
    principal: PlatformPrincipalDep,
    request: Request,
) -> _MetricsSummary:
    from agentos.interface.routes.metrics import _collect_business_rows

    rows = await _collect_business_rows()
    summary = _empty_summary()
    if rows is None:
        # 投影暂不可用（池未就绪/查询失败）：返回全 0 快照而非 500，
        # 与 /metrics 业务段缺失不致 500 的语义一致。
        return summary
    for row in rows:
        _accumulate(summary, str(row["metric"]), row.get("label") or "", int(row["value"]))
    return summary


def _empty_summary() -> _MetricsSummary:
    return _MetricsSummary(
        outbox_pending=0,
        outbox_failed=0,
        tasks_by_status={},
        cost_pending_reconciliation=0,
        cost_unresolved_total=0,
        tokens_24h={"input": 0, "output": 0},
        cost_micro_usd_24h=0,
    )


def _accumulate(summary: _MetricsSummary, metric: str, label: str, value: int) -> None:
    """把投影行累加进摘要；未知 metric 忽略（向前兼容新增指标）。"""
    if metric == "outbox_pending":
        summary.outbox_pending += value
    elif metric == "outbox_failed":
        summary.outbox_failed += value
    elif metric == "tasks_by_status":
        summary.tasks_by_status[label] = summary.tasks_by_status.get(label, 0) + value
    elif metric == "cost_pending_reconciliation":
        summary.cost_pending_reconciliation += value
    elif metric == "cost_unresolved_total":
        summary.cost_unresolved_total += value
    elif metric == "tokens_24h":
        key = label if label in ("input", "output") else "input"
        summary.tokens_24h[key] = summary.tokens_24h.get(key, 0) + value
    elif metric == "cost_micro_usd_24h":
        summary.cost_micro_usd_24h += value


# ---------------------------------------------------------------------------
# 运行监控列表
# ---------------------------------------------------------------------------


@router.get(
    "/sessions",
    summary="会话列表",
    description="平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。按 created_at 降序分页。",
    response_model=_SessionPage,
)
async def list_sessions(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    status: Annotated[str | None, Query(description="按状态过滤")] = None,
    limit: Annotated[int, Query(ge=1, le=_LIMIT_MAX, description="每页条数，上限 200")] = 50,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
) -> _SessionPage:
    uow_factory = _get_uow_factory(request)
    async with uow_factory() as uow:
        page: AdminPageView[AdminSessionSummary] = await uow.admin_queries.list_sessions(
            tenant_id=tenant, status=status, limit=limit, offset=offset
        )
    return _SessionPage(
        items=[
            _AdminSessionItem(
                id=item.id,
                user_id=item.user_id,
                title=item.title,
                status=item.status,
                created_at=item.created_at,
                updated_at=item.updated_at,
            )
            for item in page.items
        ],
        total=page.total,
    )


@router.get(
    "/tasks",
    summary="任务列表",
    description=(
        "平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。按 created_at 降序分页；"
        "input/output 消息为截断预览（≤200 字符）。"
    ),
    response_model=_TaskPage,
)
async def list_tasks(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    status: Annotated[str | None, Query(description="按状态过滤")] = None,
    session_id: Annotated[uuid.UUID | None, Query(description="按 Session 过滤")] = None,
    limit: Annotated[int, Query(ge=1, le=_LIMIT_MAX, description="每页条数，上限 200")] = 50,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
) -> _TaskPage:
    uow_factory = _get_uow_factory(request)
    async with uow_factory() as uow:
        page: AdminPageView[AdminTaskSummary] = await uow.admin_queries.list_tasks(
            tenant_id=tenant,
            status=status,
            session_id=session_id,
            limit=limit,
            offset=offset,
        )
    return _TaskPage(
        items=[
            _AdminTaskItem(
                id=item.id,
                session_id=item.session_id,
                agent_run_id=item.agent_run_id,
                status=item.status,
                input_preview=item.input_preview,
                output_preview=item.output_preview,
                error_message=item.error_message,
                created_at=item.created_at,
                updated_at=item.updated_at,
                finished_at=item.finished_at,
            )
            for item in page.items
        ],
        total=page.total,
    )


@router.get(
    "/runs",
    summary="AgentRun 列表",
    description="平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。按 created_at 降序分页。",
    response_model=_RunPage,
)
async def list_runs(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    session_id: Annotated[
        uuid.UUID | None, Query(description="按 Session 过滤（经 Task 关联）")
    ] = None,
    status: Annotated[str | None, Query(description="按状态过滤")] = None,
    limit: Annotated[int, Query(ge=1, le=_LIMIT_MAX, description="每页条数，上限 200")] = 50,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
) -> _RunPage:
    uow_factory = _get_uow_factory(request)
    async with uow_factory() as uow:
        page: AdminPageView[AdminRunSummary] = await uow.admin_queries.list_runs(
            tenant_id=tenant,
            status=status,
            session_id=session_id,
            limit=limit,
            offset=offset,
        )
    return _RunPage(
        items=[
            _AdminRunItem(
                id=item.id,
                agent_id=item.agent_id,
                status=item.status,
                metadata=item.metadata,
                created_at=item.created_at,
                updated_at=item.updated_at,
                finished_at=item.finished_at,
            )
            for item in page.items
        ],
        total=page.total,
    )


# ---------------------------------------------------------------------------
# 事件 / 日志查询
# ---------------------------------------------------------------------------


@router.get(
    "/events",
    summary="事件列表",
    description=(
        "平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。查询租户库 agent_events "
        "（按月分区），按 occurred_at 降序分页；payload_preview 为 payload 文本的"
        "截断预览（≤512 字符）。`q` 对 payload 做包含匹配（ILIKE），不依赖 Elasticsearch。"
    ),
    response_model=_EventPage,
)
async def list_events(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    session_id: Annotated[uuid.UUID | None, Query(description="按 Session 过滤")] = None,
    task_id: Annotated[uuid.UUID | None, Query(description="按 Task 精确追踪调用链路")] = None,
    type: Annotated[str | None, Query(description="按事件类型过滤")] = None,
    since: Annotated[datetime | None, Query(description="起始时间（ISO 8601，含边界）")] = None,
    until: Annotated[datetime | None, Query(description="结束时间（ISO 8601，含边界）")] = None,
    q: Annotated[str | None, Query(description="payload 文本模糊匹配")] = None,
    limit: Annotated[int, Query(ge=1, le=_LIMIT_MAX, description="每页条数，上限 200")] = 100,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
) -> _EventPage:
    uow_factory = _get_uow_factory(request)
    async with uow_factory() as uow:
        page: AdminPageView[AdminEventSummary] = await uow.admin_queries.list_events(
            tenant_id=tenant,
            session_id=session_id,
            task_id=task_id,
            event_type=type,
            since=since,
            until=until,
            q=q,
            limit=limit,
            offset=offset,
        )
    return _EventPage(
        items=[
            _AdminEventItem(
                id=item.id,
                session_id=item.session_id,
                task_id=item.task_id,
                sequence=item.sequence,
                type=item.event_type,
                occurred_at=item.occurred_at,
                payload_preview=item.payload_preview,
                payload_size=item.payload_size,
                task_status=item.task_status,
                task_error=item.task_error,
                usage=_event_usage_dto(item.usage),
                tool=_event_tool_dto(item.tool),
            )
            for item in page.items
        ],
        total=page.total,
    )


@router.get(
    "/events/{event_id}",
    summary="事件详情",
    description="平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。返回事件原始 payload。",
    response_model=_AdminEventDetail,
)
async def get_event(
    event_id: uuid.UUID,
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
) -> _AdminEventDetail:
    uow_factory = _get_uow_factory(request)
    session_events: list[Any] = []
    async with uow_factory() as uow:
        event = await uow.events.get_by_id(event_id, tenant)
        task = (
            await uow.tasks.get(event.task_id, tenant)
            if event is not None and event.task_id is not None
            else None
        )
        ordinal = None
        if event is not None:
            # 详情需要两件上下文：该事件在本请求里的序号、本次请求的工具调用统计。
            # 两者都来自同一份会话事件，一次加载、两次复用。
            session_events = await uow.events.load_session_events(event.session_id, tenant)
            if event.task_id is not None and event.event_type.value in (
                "tool_result",
                "tool_error",
            ):
                ordinal = _tool_call_ordinal(event, session_events)
    if event is None:
        raise HTTPException(status_code=404, detail="事件不存在")
    tool = _tool_from_payload(event.payload, event.event_type.value)
    if tool is not None and ordinal is not None:
        tool = tool.model_copy(update={"call_ordinal": ordinal})
    task_tools = _task_tool_stats(event.task_id, event.session_id, session_events)
    return _AdminEventDetail(
        id=event.id,
        session_id=event.session_id,
        task_id=event.task_id,
        sequence=event.sequence or 0,
        type=event.event_type.value,
        occurred_at=event.occurred_at,
        payload=event.payload,
        task_status=task.status.value if task is not None else None,
        task_error=task.error_message if task is not None else None,
        usage=_usage_from_payload(event.payload, event.event_type.value),
        tool=tool,
        task_tools=task_tools,
        task_tool_total=sum(item.calls for item in task_tools),
    )


def _task_tool_stats(
    task_id: uuid.UUID | None,
    session_id: uuid.UUID,
    session_events: list[Any],
) -> list[_EventToolStat]:
    """本次请求（同一 task）里每个工具各被调用了多少次。

    口径与列表一致：只数 tool_result / tool_error（真正执行过的事件），
    按 payload.tool_name 归并。列表端点已经按 session 加载，这里复用同一份
    数据，不再多查一次库。
    """
    if task_id is None:
        return []
    tally: dict[str, _EventToolStat] = {}
    for item in session_events:
        if item.task_id != task_id or item.session_id != session_id:
            continue
        if item.event_type.value not in ("tool_result", "tool_error"):
            continue
        name = item.payload.get("tool_name")
        if not isinstance(name, str) or not name:
            continue
        stat = tally.setdefault(name, _EventToolStat(name=name, calls=0))
        stat.calls += 1
        if item.event_type.value == "tool_result":
            stat.success += 1
        else:
            error = item.payload.get("error")
            # 与列表口径一致：tool_error 且错误为「结果未知」类，单独计 unknown。
            if isinstance(error, str) and error in ("tool_cancelled", "ToolExecutorError"):
                stat.unknown += 1
            else:
                stat.failed += 1
    return sorted(tally.values(), key=lambda item: (-item.calls, item.name))


def _tool_call_ordinal(event: Any, session_events: list[Any]) -> int:
    """该工具在本次请求（同一 task）里的第几次调用，与列表 SQL 同口径。

    列表用窗口函数按 (task_id, tool_name) 编号；详情端点在会话事件里按
    sequence 顺序复算，保证两处显示一致。
    """
    tool_name = event.payload.get("tool_name")
    if not isinstance(tool_name, str) or not tool_name:
        return 0
    ordinal = 0
    for item in session_events:
        if item.task_id != event.task_id:
            continue
        if (item.sequence or 0) > (event.sequence or 0):
            continue
        if item.event_type.value not in ("tool_result", "tool_error"):
            continue
        if item.payload.get("tool_name") != tool_name:
            continue
        ordinal += 1
    return ordinal


@router.get(
    "/usage-summary",
    summary="租户用量汇总（管理面）",
    description=(
        "平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。返回与 `GET /v1/usage/summary` "
        "同口径的用量汇总，可额外按 `session_id` 收窄，供日志监控页显示当前会话/窗口的"
        "调用次数与费用。模型费用透传 New API 结算结果，工具只返回次数。"
    ),
    response_model=UsageSummaryResponse,
)
async def admin_usage_summary(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    session_id: Annotated[uuid.UUID | None, Query(description="按 Session 收窄")] = None,
    since: Annotated[datetime | None, Query(description="窗口起点（ISO 8601）")] = None,
    until: Annotated[datetime | None, Query(description="窗口终点（ISO 8601），不含")] = None,
    model_limit: Annotated[int, Query(ge=1, le=50, description="按模型明细最大条数")] = 10,
) -> UsageSummaryResponse:
    service = getattr(request.app.state.container, "usage_service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    summary = await service.summarize(
        tenant_id=tenant,
        since=since,
        until=until,
        session_id=session_id,
        model_limit=model_limit,
    )
    return UsageSummaryResponse.from_domain(summary)


# ---------------------------------------------------------------------------
# 商业监控增强：执行健康 / 计费排行 / 趋势序列 / 租户配额 / 告警评估
# ---------------------------------------------------------------------------


class _ExecutionToolStatItem(BaseModel):
    tool_name: str
    total_calls: int
    succeeded_calls: int
    failed_calls: int
    timed_out_calls: int
    unknown_calls: int
    retry_count: int
    failure_rate: float
    avg_duration_ms: float


class _OutboxFailureItem(BaseModel):
    topic: str
    failure_reason: str
    failed_count: int
    last_failed_at: str | None = None


class _WorkerHealthItem(BaseModel):
    worker_id: str
    active_tasks: int
    active_executions: int
    last_seen_at: str | None = None


class _ExecutionHealthResponse(BaseModel):
    window_hours: int
    total_executions: int
    total_retries: int
    avg_duration_ms: float
    p95_duration_ms: float
    by_status: dict[str, int]
    tools: list[_ExecutionToolStatItem]
    outbox_failures: list[_OutboxFailureItem]
    active_workers: list[_WorkerHealthItem]


class _TenantBillingItem(BaseModel):
    tenant_id: str
    input_tokens: int
    output_tokens: int
    total_tokens: int
    tool_calls: int
    cost_micro_usd: int
    cost_usd: float
    unresolved_cost_records: int
    task_total: int
    task_completed: int
    task_failed: int
    task_success_rate: float


class _TenantBillingResponse(BaseModel):
    window_days: int
    items: list[_TenantBillingItem]


class _TimeseriesBucket(BaseModel):
    bucket: str
    total_tokens: int
    cost_micro_usd: int
    cost_usd: float
    tool_calls: int
    task_total: int
    task_failed: int


class _TimeseriesResponse(BaseModel):
    granularity: str
    window_hours: int
    buckets: list[_TimeseriesBucket]


class _AlertItem(BaseModel):
    severity: str = Field(..., description="告警级别：critical / warning / info")
    code: str = Field(..., description="告警规则编码")
    title: str = Field(..., description="告警标题")
    detail: str = Field(..., description="告警说明")
    metric_value: float = Field(..., description="当前观测值")
    threshold: float = Field(..., description="触发阈值")


class _AlertsResponse(BaseModel):
    status: str = Field(..., description="总体状态：healthy / warning / critical")
    checked_at: str
    alerts: list[_AlertItem]


class _WebhookTestRequest(BaseModel):
    webhook_url: str = Field(
        ..., min_length=8, max_length=1024, description="钉钉/飞书/企微 Webhook URL"
    )
    channel_name: str = Field("AgentOS 告警通道", max_length=80, description="通道备注名")


class _WebhookTestResponse(BaseModel):
    ok: bool
    status_code: int
    message: str


@router.get(
    "/execution-health",
    summary="执行健康与重试细分指标",
    description=(
        "平台管理员专用（纯只读）。返回窗口内 Durable Execution 状态分布、总重试次数、"
        "平均/P95 耗时、工具失败率排行、Outbox 失败终态原因聚合及当前活跃 Worker 负载。"
    ),
    response_model=_ExecutionHealthResponse,
)
async def execution_health(
    principal: PlatformPrincipalDep,
    hours: Annotated[int, Query(ge=1, le=720, description="统计窗口（小时）")] = 24,
) -> _ExecutionHealthResponse:
    from agentos.infrastructure.postgres.admin_analytics_repository import (
        PostgresAdminAnalyticsRepository,
    )

    data = await PostgresAdminAnalyticsRepository().get_execution_health(hours=hours)
    return _ExecutionHealthResponse(**data)


@router.get(
    "/billing/tenants",
    summary="跨租户商业用量与费用排行",
    description=(
        "平台管理员专用（纯只读）。跨租户汇总窗口内 Token、权威费用、工具调用与任务成功率。"
    ),
    response_model=_TenantBillingResponse,
)
async def billing_tenants(
    principal: PlatformPrincipalDep,
    days: Annotated[int, Query(ge=1, le=365, description="统计窗口（天）")] = 7,
    limit: Annotated[int, Query(ge=1, le=_LIMIT_MAX, description="返回最大租户数")] = 50,
) -> _TenantBillingResponse:
    from agentos.infrastructure.postgres.admin_analytics_repository import (
        PostgresAdminAnalyticsRepository,
    )

    items = await PostgresAdminAnalyticsRepository().get_tenant_billing_ranking(
        days=days, limit=limit
    )
    return _TenantBillingResponse(
        window_days=days,
        items=[_TenantBillingItem(**item) for item in items],
    )


@router.get(
    "/metrics-timeseries",
    summary="监控趋势时间序列",
    description="平台管理员专用（纯只读）。按小时或天分桶返回 Token、费用、任务量与失败趋势。",
    response_model=_TimeseriesResponse,
)
async def metrics_timeseries(
    principal: PlatformPrincipalDep,
    granularity: Annotated[str, Query(description="时间粒度：hour 或 day")] = "hour",
    hours: Annotated[int, Query(ge=1, le=2160, description="统计窗口（小时）")] = 24,
) -> _TimeseriesResponse:
    from agentos.infrastructure.postgres.admin_analytics_repository import (
        PostgresAdminAnalyticsRepository,
    )

    if granularity not in ("hour", "day"):
        raise HTTPException(status_code=400, detail="granularity 仅支持 hour 或 day")
    buckets = await PostgresAdminAnalyticsRepository().get_metrics_timeseries(
        granularity=granularity, hours=hours
    )
    return _TimeseriesResponse(
        granularity=granularity,
        window_hours=hours,
        buckets=[_TimeseriesBucket(**item) for item in buckets],
    )


@router.get(
    "/quota",
    summary="租户配额水位（管理面）",
    description="平台管理员专用，需 X-AgentOS-Tenant 指定目标租户。返回配额上限、已用与剩余。",
    response_model=QuotaResponse,
)
async def admin_tenant_quota(
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
    window_hours: Annotated[int, Query(ge=1, le=24, description="用量统计窗口（小时）")] = 1,
) -> QuotaResponse:
    quota_service = getattr(request.app.state.container, "quota_service", None)
    if quota_service is None:
        raise HTTPException(status_code=503, detail="配额服务尚未就绪，请稍后重试")
    overview = await quota_service.get_quota_overview(tenant_id=tenant, window_hours=window_hours)
    return QuotaResponse(
        tenant_id=overview.tenant_id,
        window_hours=overview.window_hours,
        token_used=overview.token_used,
        token_limit=overview.token_limit,
        token_remaining=overview.token_remaining,
        tool_calls_used=overview.tool_calls_used,
        tool_calls_limit=overview.tool_calls_limit,
        tool_calls_remaining=overview.tool_calls_remaining,
        inflight_tasks=overview.inflight_tasks,
        inflight_tasks_limit=overview.inflight_tasks_limit,
        inflight_tasks_remaining=overview.inflight_tasks_remaining,
        exceeded=overview.exceeded,
        exceeded_reason=overview.exceeded_reason,
        checked_at=overview.checked_at,
    )


@router.get(
    "/alerts",
    summary="平台实时健康告警评估",
    description=(
        "平台管理员专用（纯只读）。基于 Outbox 失败、费用未对账、执行超时/UNKNOWN 与任务失败率"
        "评估当前告警。"
    ),
    response_model=_AlertsResponse,
)
async def evaluate_alerts(
    principal: PlatformPrincipalDep,
) -> _AlertsResponse:
    from datetime import UTC

    from agentos.infrastructure.postgres.admin_analytics_repository import (
        PostgresAdminAnalyticsRepository,
    )
    from agentos.interface.routes.metrics import _collect_business_rows

    rows = await _collect_business_rows()
    summary = _empty_summary()
    if rows is not None:
        for row in rows:
            _accumulate(summary, str(row["metric"]), row.get("label") or "", int(row["value"]))

    health = await PostgresAdminAnalyticsRepository().get_execution_health(hours=24)
    alerts: list[_AlertItem] = []

    if summary.outbox_failed > 0:
        alerts.append(
            _AlertItem(
                severity="critical",
                code="OUTBOX_DLQ_NON_EMPTY",
                title="Outbox 存在失败终态消息",
                detail=(
                    f"当前有 {summary.outbox_failed} 条消息进入数据库 DLQ，"
                    "请排查下游队列或消费端异常。"
                ),
                metric_value=float(summary.outbox_failed),
                threshold=0.0,
            )
        )
    if summary.outbox_pending > 100:
        alerts.append(
            _AlertItem(
                severity="warning",
                code="OUTBOX_BACKLOG_HIGH",
                title="Outbox 待投递消息积压偏高",
                detail=(
                    f"当前待投递 {summary.outbox_pending} 条，"
                    "建议检查 Outbox 中继进程与 RabbitMQ 连接。"
                ),
                metric_value=float(summary.outbox_pending),
                threshold=100.0,
            )
        )
    if summary.cost_unresolved_total > 0:
        alerts.append(
            _AlertItem(
                severity="warning",
                code="COST_UNRESOLVED_PRESENT",
                title="存在未确认权威费用的模型调用",
                detail=(
                    f"累计 {summary.cost_unresolved_total} 笔调用未能从 New API 对账取回权威费用，"
                    "请检查计费对账任务。"
                ),
                metric_value=float(summary.cost_unresolved_total),
                threshold=0.0,
            )
        )

    exec_by_status: dict[str, int] = health.get("by_status", {})
    unknown_execs = int(exec_by_status.get("unknown", 0))
    timed_out_execs = int(exec_by_status.get("timed_out", 0))
    if unknown_execs > 0:
        alerts.append(
            _AlertItem(
                severity="critical",
                code="EXECUTION_UNKNOWN_STATUS",
                title="近 24h 出现结果未知（UNKNOWN）长任务",
                detail=(
                    f"共 {unknown_execs} 次工具执行副作用不确定，"
                    "请关注对应工具健康状态与租约续租情况。"
                ),
                metric_value=float(unknown_execs),
                threshold=0.0,
            )
        )
    if timed_out_execs > 0:
        alerts.append(
            _AlertItem(
                severity="warning",
                code="EXECUTION_TIMEOUT_DETECTED",
                title="近 24h 存在工具执行超时",
                detail=(
                    f"共 {timed_out_execs} 次工具执行触发超时保护，"
                    "可在下方工具失败率排行中定位慢工具。"
                ),
                metric_value=float(timed_out_execs),
                threshold=0.0,
            )
        )

    total_tasks = sum(summary.tasks_by_status.values())
    failed_tasks = int(summary.tasks_by_status.get("failed", 0))
    if total_tasks >= 10:
        fail_rate = round((failed_tasks / total_tasks) * 100.0, 2)
        if fail_rate >= 10.0:
            alerts.append(
                _AlertItem(
                    severity="warning",
                    code="TASK_FAILURE_RATE_HIGH",
                    title="全局任务失败率偏高",
                    detail=(
                        f"当前任务失败率为 {fail_rate}%"
                        f"（失败 {failed_tasks} / 总计 {total_tasks}）。"
                    ),
                    metric_value=fail_rate,
                    threshold=10.0,
                )
            )

    overall = "healthy"
    if any(a.severity == "critical" for a in alerts):
        overall = "critical"
    elif any(a.severity == "warning" for a in alerts):
        overall = "warning"

    return _AlertsResponse(
        status=overall,
        checked_at=datetime.now(UTC).isoformat(),
        alerts=alerts,
    )


@router.post(
    "/alerts/test-webhook",
    summary="测试告警 Webhook 连通性",
    description="平台管理员专用。向配置的钉钉/飞书/企微 Webhook 发送一条连通性测试消息。",
    response_model=_WebhookTestResponse,
)
async def test_alert_webhook(
    principal: PlatformPrincipalDep,
    body: _WebhookTestRequest,
) -> _WebhookTestResponse:
    import httpx

    url = body.webhook_url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Webhook URL 必须以 http:// 或 https:// 开头")

    content_text = (
        f"[AgentOS 告警测试] 通道「{body.channel_name}」连通性校验成功，"
        f"操作人：{principal.user_id}。"
    )
    payload = {
        "msg_type": "text",
        "msgtype": "text",
        "content": {"text": content_text},
        "text": {"content": content_text},
    }
    try:
        async with httpx.AsyncClient(timeout=5.0, follow_redirects=False) as client:
            resp = await client.post(url, json=payload)
        ok = 200 <= resp.status_code < 300
        return _WebhookTestResponse(
            ok=ok,
            status_code=resp.status_code,
            message="Webhook 测试消息已送达" if ok else f"远端返回 HTTP {resp.status_code}",
        )
    except httpx.HTTPError as exc:
        return _WebhookTestResponse(
            ok=False,
            status_code=0,
            message=f"Webhook 发送失败：{exc}",
        )


@router.get(
    "/tasks/{task_id}/tree",
    summary="查询 Task 父子调用树及全树成本归集",
    description=(
        "平台管理员专用（需 X-AgentOS-Tenant 头）。自动追溯至 root_task_id，"
        "返回主从 Agent 层级结构、运行状态、每节点及全树累计 Token 与费用。"
    ),
)
async def get_task_tree(
    task_id: uuid.UUID,
    principal: PlatformPrincipalDep,
    tenant: PlatformTenantDep,
    request: Request,
) -> dict[str, Any]:
    _ = principal
    uow_factory = getattr(request.app.state.container, "uow_factory", None)
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    from agentos.application.subagent_service import SubAgentService

    return await SubAgentService(uow_factory).get_task_tree(
        tenant_id=tenant,
        task_id=task_id,
    )
