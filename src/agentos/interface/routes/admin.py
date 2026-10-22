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
)
from agentos.interface.platform_auth import require_platform_principal, require_platform_tenant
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


class _AdminEventItem(BaseModel):
    id: uuid.UUID = Field(..., description="事件唯一标识")
    session_id: uuid.UUID = Field(..., description="所属 Session 标识")
    sequence: int = Field(..., description="Session 内单调递增序号")
    type: str = Field(..., description="事件类型")
    occurred_at: datetime = Field(..., description="发生时间（UTC）")
    payload_preview: str = Field(..., description="payload 文本截断预览（≤512 字符）")
    payload_size: int = Field(0, description="payload 全文字符数")


class _AdminEventDetail(BaseModel):
    id: uuid.UUID
    session_id: uuid.UUID
    sequence: int
    type: str
    occurred_at: datetime
    payload: dict[str, Any] = Field(..., description="事件原始 payload（JSON 原样）")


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
                sequence=item.sequence,
                type=item.event_type,
                occurred_at=item.occurred_at,
                payload_preview=item.payload_preview,
                payload_size=item.payload_size,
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
    async with uow_factory() as uow:
        event = await uow.events.get_by_id(event_id, tenant)
    if event is None:
        raise HTTPException(status_code=404, detail="事件不存在")
    return _AdminEventDetail(
        id=event.id,
        session_id=event.session_id,
        sequence=event.sequence or 0,
        type=event.event_type.value,
        occurred_at=event.occurred_at,
        payload=event.payload,
    )
