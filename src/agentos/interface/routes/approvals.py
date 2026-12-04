"""人工审批路由：查看待审批单并作出批准/拒绝。

路由：
  GET  /v1/approvals?task_id=          列出某 Task 下待审批的单据
  GET  /v1/approvals/{approval_id}     查询单个审批单
  POST /v1/approvals/{approval_id}/decision  批准或拒绝

规则：
- **当前没有生产者**：工具准入只由可见范围 + 用户授权决定，执行边界不会因
  ``risk_level`` 创建审批单。本组接口保留给后续「与用户交互式确认」流程接入。
- 决策只接受 PENDING；已终态再决策返回 409。
- 作用域固定为令牌租户，跨租户访问返回 404（不暴露存在性）。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.application.approval_service import ApprovalApplicationService
from agentos.domain.approval import Approval
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.interface.auth_deps import PrincipalDep
from agentos.interface.permission_guard import require_permission

router = APIRouter(prefix="/v1/approvals", tags=["人工审批"])


# ── DTO ──────────────────────────────────────────────────────────────────


class ApprovalResponse(BaseModel):
    id: uuid.UUID = Field(..., description="审批单标识")
    tenant_id: str = Field(..., description="所属租户")
    task_id: uuid.UUID = Field(..., description="被阻断的 Task")
    run_id: uuid.UUID = Field(..., description="被阻断的 Run")
    prompt: str = Field(..., description="给审批人看的说明")
    status: str = Field(..., description="pending / approved / rejected / expired")
    expires_at: datetime = Field(..., description="截止时间（UTC）")
    decided_by: str | None = Field(None, description="决策人；未决策时为 null")
    decision_reason: str | None = Field(None, description="决策理由")
    metadata: dict[str, Any] = Field(default_factory=dict, description="含 tool_name / risk_level")
    created_at: datetime = Field(..., description="创建时间（UTC）")

    @classmethod
    def from_domain(cls, approval: Approval) -> ApprovalResponse:
        return cls(
            id=approval.id,
            tenant_id=approval.tenant_id,
            task_id=approval.task_id,
            run_id=approval.run_id,
            prompt=approval.prompt,
            status=approval.status.value,
            expires_at=approval.expires_at,
            decided_by=approval.decided_by,
            decision_reason=approval.decision_reason,
            metadata=approval.metadata,
            created_at=approval.created_at,
        )


class DecideApprovalRequest(BaseModel):
    approved: bool = Field(..., description="true 批准，false 拒绝")
    reason: str = Field("", description="决策理由，写入审批单")


def _get_service(request: Request) -> ApprovalApplicationService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return ApprovalApplicationService(uow_factory=uow_factory)


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.get(
    "",
    dependencies=[require_permission("agentos:api:approval:read")],
    response_model=list[ApprovalResponse],
)
async def list_pending_approvals(
    request: Request,
    principal: PrincipalDep,
    task_id: Annotated[uuid.UUID, Query(description="列出该 Task 下待审批的单据")],
) -> list[ApprovalResponse]:
    approvals = await _get_service(request).list_pending(
        tenant_id=principal.tenant_id, task_id=task_id
    )
    return [ApprovalResponse.from_domain(a) for a in approvals]


@router.get(
    "/{approval_id}",
    dependencies=[require_permission("agentos:api:approval:read")],
    response_model=ApprovalResponse,
)
async def get_approval(
    approval_id: uuid.UUID, request: Request, principal: PrincipalDep
) -> ApprovalResponse:
    try:
        approval = await _get_service(request).get(
            tenant_id=principal.tenant_id, approval_id=approval_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="审批单不存在") from None
    return ApprovalResponse.from_domain(approval)


@router.post(
    "/{approval_id}/decision",
    dependencies=[require_permission("agentos:api:approval:decide")],
    response_model=ApprovalResponse,
)
async def decide_approval(
    approval_id: uuid.UUID,
    body: DecideApprovalRequest,
    request: Request,
    principal: PrincipalDep,
) -> ApprovalResponse:
    """批准或拒绝；决策与恢复在同一事务：批准/拒绝后任务自动重投续跑。

    批准 → 任务重投，挂起的工具调用由审批闸放行执行；
    拒绝 → 任务同样重投，该调用记 FAILED，模型收到拒绝反馈后可改道。
    决策时任务尚未翻转 WAITING（竞态）则只保留决策事实，由过期扫描兜底恢复。
    """
    try:
        approval = await _get_service(request).decide(
            tenant_id=principal.tenant_id,
            approval_id=approval_id,
            approved=body.approved,
            decided_by=principal.user_id,
            reason=body.reason,
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="审批单不存在") from None
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    return ApprovalResponse.from_domain(approval)


__all__ = ["router"]
