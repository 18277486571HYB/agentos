"""用量计量接口：只返回用量事实，不提供定价、余额或结算。

路由：
  GET /v1/usage/summary    窗口内的 token/费用总账 + 按模型明细 + 按工具次数
  GET /v1/usage/records    窗口内的用量明细分页（时间倒序）
  GET /v1/usage/quota      当前租户的配额上限、已用与剩余

口径：

- **模型**：费用来自 New API 的权威结算（``llm_cost``），AgentOS 不自行定价。
  窗口内仍有调用未取到费用时返回 ``unresolved_cost_records``，金额可能偏低。
- **工具**：只有次数，没有金额。``attempts`` 是执行尝试次数，
  ``logical_calls`` 是按模型 tool_call.id 去重后的逻辑调用次数；业务侧
  自行决定按哪个口径计费。

规则：
- tenant_id 一律取自已认证 Principal，禁止从查询参数接受租户。
- 只读：不写入、不修改任何用量事实。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.application.usage_query_service import UsageQueryService
from agentos.domain.usage import UsageCategory, UsageRecord, UsageSummary
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1", tags=["用量计量"])


async def get_principal(request: Request) -> Principal:
    """从 Authorization: Bearer <token> 提取 Principal（与 runs 路由同一套语义）。"""
    from agentos.security.ports import AuthenticationError

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    token = auth_header[len("Bearer ") :]
    verifier = request.app.state.container.token_verifier
    principal = await verifier.verify(token)

    from agentos.bootstrap.rate_limit_runtime import get_rate_limiter
    from agentos.infrastructure.postgres.tenant_context import bind_tenant
    from agentos.infrastructure.throttling.dependency import enforce
    from agentos.interface.platform_auth import ensure_tenant_active

    enforce(principal, get_rate_limiter())
    await ensure_tenant_active(request, principal.tenant_id)
    bind_tenant(principal.tenant_id)
    return principal


PrincipalDep = Annotated[Principal, Depends(get_principal)]


def _get_service(request: Request) -> UsageQueryService:
    service = getattr(request.app.state.container, "usage_service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return service


# ---------------------------------------------------------------------------
# DTO
# ---------------------------------------------------------------------------


class UsageModelItem(BaseModel):
    model_id: str = Field(..., description="模型标识")
    input_tokens: int = Field(..., description="输入 token 数")
    output_tokens: int = Field(..., description="输出 token 数")
    total_tokens: int = Field(..., description="输入 + 输出 token 数")
    cost_micro_usd: int = Field(..., description="New API 结算的权威费用（微美元）")
    cost_usd: float = Field(..., description="同上，换算为美元")
    unresolved_cost_records: int = Field(..., description="窗口内仍未取到费用的调用数")


class UsageToolItem(BaseModel):
    tool_name: str = Field(..., description="工具名")
    attempts: int = Field(..., description="执行尝试次数（每次执行一条记录）")
    logical_calls: int = Field(..., description="按模型 tool_call.id 去重后的逻辑调用次数")
    success: int = Field(..., description="判定为成功的次数")
    failed: int = Field(..., description="确认失败且无副作用的次数")
    unknown: int = Field(..., description="结果未知（超时/异常/取消）的次数")


class UsageSummaryResponse(BaseModel):
    tenant_id: str = Field(..., description="租户标识")
    since: datetime = Field(..., description="窗口起点（UTC）")
    until: datetime | None = Field(None, description="窗口终点（UTC），null 表示到现在")
    input_tokens: int = Field(..., description="输入 token 总数")
    output_tokens: int = Field(..., description="输出 token 总数")
    total_tokens: int = Field(..., description="token 总数")
    tool_attempts: int = Field(..., description="工具执行尝试总次数")
    tool_logical_calls: int = Field(..., description="工具逻辑调用总次数（去重）")
    cost_micro_usd: int = Field(..., description="已确认的模型费用合计（微美元）")
    cost_usd: float = Field(..., description="已确认的模型费用合计（美元）")
    cost_records: int = Field(..., description="已确认费用的调用笔数")
    unresolved_cost_records: int = Field(..., description="费用仍未确认的调用笔数")
    models: list[UsageModelItem] = Field(default_factory=list, description="按模型明细")
    tools: list[UsageToolItem] = Field(default_factory=list, description="按工具次数明细")

    @classmethod
    def from_domain(cls, summary: UsageSummary) -> UsageSummaryResponse:
        return cls(
            tenant_id=summary.tenant_id,
            since=summary.since,
            until=summary.until,
            input_tokens=summary.input_tokens,
            output_tokens=summary.output_tokens,
            total_tokens=summary.total_tokens,
            tool_attempts=summary.tool_calls,
            tool_logical_calls=sum(item.logical_calls for item in summary.tools),
            cost_micro_usd=summary.cost_micro_usd,
            cost_usd=summary.cost_usd,
            cost_records=summary.cost_records,
            unresolved_cost_records=summary.unresolved_cost_records,
            models=[
                UsageModelItem(
                    model_id=item.model_id,
                    input_tokens=item.input_tokens,
                    output_tokens=item.output_tokens,
                    total_tokens=item.total_tokens,
                    cost_micro_usd=item.cost_micro_usd,
                    cost_usd=item.cost_micro_usd / 1_000_000,
                    unresolved_cost_records=item.unresolved_cost_records,
                )
                for item in summary.models
            ],
            tools=[
                UsageToolItem(
                    tool_name=item.tool_name,
                    attempts=item.attempts,
                    logical_calls=item.logical_calls,
                    success=item.success,
                    failed=item.failed,
                    unknown=item.unknown,
                )
                for item in summary.tools
            ],
        )


class UsageRecordItem(BaseModel):
    id: uuid.UUID = Field(..., description="用量记录唯一标识")
    category: str = Field(..., description="用量类别")
    quantity: int = Field(..., description="用量数值")
    model_id: str | None = Field(None, description="模型标识；非模型用量为 null")
    unit_cost_micro_usd: int = Field(..., description="单位成本（微美元），0 表示未计费")
    cost_micro_usd: int = Field(..., description="本条记录成本 = quantity × unit_cost")
    correlation_id: str | None = Field(None, description="同一逻辑调用的关联键")
    session_id: uuid.UUID | None = Field(None, description="所属 Session")
    task_id: uuid.UUID | None = Field(None, description="所属 Task")
    run_id: uuid.UUID | None = Field(None, description="所属 AgentRun")
    occurred_at: datetime = Field(..., description="发生时间（UTC）")
    metadata: dict[str, Any] = Field(default_factory=dict, description="附加计量信息")

    @classmethod
    def from_domain(cls, record: UsageRecord) -> UsageRecordItem:
        return cls(
            id=record.id,
            category=record.category.value,
            quantity=record.quantity,
            model_id=record.model_id,
            unit_cost_micro_usd=record.unit_cost_micro_usd,
            cost_micro_usd=record.total_cost_micro_usd,
            correlation_id=record.correlation_id,
            session_id=record.session_id,
            task_id=record.task_id,
            run_id=record.run_id,
            occurred_at=record.occurred_at,
            metadata=dict(record.metadata),
        )


class UsageRecordPageResponse(BaseModel):
    items: list[UsageRecordItem] = Field(default_factory=list, description="当前页明细")
    total: int = Field(..., description="同条件总记录数")
    limit: int = Field(..., description="本页条数上限")
    offset: int = Field(..., description="本页偏移量")


class QuotaResponse(BaseModel):
    tenant_id: str = Field(..., description="租户标识")
    window_hours: int = Field(..., description="用量统计窗口（小时），默认 1")
    token_used: int = Field(..., description="窗口内 token 用量")
    token_limit: int = Field(..., description="每小时 token 上限；0 表示不限制")
    token_remaining: int | None = Field(None, description="剩余 token；null 表示不限制")
    tool_calls_used: int = Field(..., description="窗口内工具调用次数")
    tool_calls_limit: int = Field(..., description="每小时工具调用上限；0 表示不限制")
    tool_calls_remaining: int | None = Field(None, description="剩余工具调用次数；null 表示不限制")
    inflight_tasks: int = Field(..., description="当前未结束的任务数（排队/执行中/等待/暂停）")
    inflight_tasks_limit: int = Field(..., description="在途任务上限；0 表示不限制")
    inflight_tasks_remaining: int | None = Field(
        None, description="剩余在途任务名额；null 表示不限制"
    )
    exceeded: bool = Field(..., description="是否已触发任一上限")
    exceeded_reason: str = Field("", description="触发上限的原因，未触发时为空")
    checked_at: datetime = Field(..., description="计算时间（UTC）")


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


@router.get(
    "/usage/summary",
    summary="租户用量汇总",
    description=(
        "返回指定窗口内的模型 token 与 New API 权威费用、按模型明细，以及工具调用次数。\n\n"
        "- 模型费用只累加已由成本对账确认的调用；`unresolved_cost_records` > 0 时金额可能偏低。\n"
        "- 工具只返回次数（尝试/逻辑调用/成功/失败/未知），不含任何金额。\n"
        "- `since` 缺省为最近 24 小时；`until` 缺省为当前时间。"
    ),
    response_model=UsageSummaryResponse,
)
async def get_usage_summary(
    request: Request,
    principal: PrincipalDep,
    since: Annotated[datetime | None, Query(description="窗口起点（ISO 8601）")] = None,
    until: Annotated[datetime | None, Query(description="窗口终点（ISO 8601），不含")] = None,
    model_limit: Annotated[int, Query(ge=1, le=50, description="按模型明细最大条数")] = 10,
) -> UsageSummaryResponse:
    service = _get_service(request)
    summary = await service.summarize(
        tenant_id=principal.tenant_id,
        since=since,
        until=until,
        model_limit=model_limit,
    )
    return UsageSummaryResponse.from_domain(summary)


@router.get(
    "/usage/records",
    summary="租户用量明细",
    description=(
        "按时间倒序返回用量事实记录，可按 `category` 与 `tool_name` 过滤。\n\n"
        "- 记录 append-only，业务侧可据此做增量同步或对账。\n"
        "- 分页统一 `limit`/`offset`，响应含 `total`。"
    ),
    response_model=UsageRecordPageResponse,
)
async def list_usage_records(
    request: Request,
    principal: PrincipalDep,
    since: Annotated[datetime | None, Query(description="窗口起点（ISO 8601）")] = None,
    until: Annotated[datetime | None, Query(description="窗口终点（ISO 8601），不含")] = None,
    category: Annotated[str | None, Query(description="用量类别过滤")] = None,
    tool_name: Annotated[str | None, Query(description="工具名过滤（仅 tool_call 记录）")] = None,
    limit: Annotated[int, Query(ge=1, le=200, description="本页最大条数")] = 50,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
) -> UsageRecordPageResponse:
    parsed_category: UsageCategory | None = None
    if category is not None:
        try:
            parsed_category = UsageCategory(category)
        except ValueError as exc:
            allowed = ", ".join(item.value for item in UsageCategory)
            raise HTTPException(
                status_code=400,
                detail=f"未知的用量类别 {category!r}，可选值：{allowed}",
            ) from exc

    service = _get_service(request)
    page = await service.list_records(
        tenant_id=principal.tenant_id,
        since=since,
        until=until,
        category=parsed_category,
        tool_name=tool_name,
        limit=limit,
        offset=offset,
    )
    return UsageRecordPageResponse(
        items=[UsageRecordItem.from_domain(record) for record in page.items],
        total=page.total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/usage/quota",
    summary="租户配额状态",
    description=(
        "返回当前租户的配额上限、已用量与剩余量。\n\n"
        "- token / 工具调用按小时窗口统计，`limit` 为 0 表示不限制。\n"
        "- `inflight_tasks` 是未结束的任务数（排队 + 执行中 + 等待 + 暂停），"
        "用于「在途任务上限」判断，跨所有副本一致。\n"
        "- `exceeded` 为 true 时，新的任务提交会被拒绝（HTTP 429）。\n"
        "- 本接口只读，不提供任何计费、余额或扣费口径。"
    ),
    response_model=QuotaResponse,
)
async def get_quota_status(
    request: Request,
    principal: PrincipalDep,
    window_hours: Annotated[int, Query(ge=1, le=24, description="用量统计窗口（小时）")] = 1,
) -> QuotaResponse:
    quota_service = getattr(request.app.state.container, "quota_service", None)
    if quota_service is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    overview = await quota_service.get_quota_overview(
        tenant_id=principal.tenant_id, window_hours=window_hours
    )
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
