"""ApprovalApplicationService：人工确认单的查询与决策。

规则：
- 这是一套**保留能力**：当前没有任何代码创建审批单。工具准入只由可见范围与
  用户授权决定（``visibility`` + ``os_tool_grants``），与 ``risk_level`` 无关。
  审批单留给后续「与用户交互式确认」的流程接入；本服务届时只负责让人看见它
  并作出决定。
- 决策只接受 PENDING → APPROVED/REJECTED；已终态再决策返回 409。
- 决策人与理由写进审批单，同时作为审计信息保留。

已知边界：批准后不会自动续跑 —— 需要接入方自行在批准后重新提交任务。
自动续跑需要 Task 状态机与队列重排，尚未实现。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.domain.approval import Approval, ApprovalAlreadyTerminalError
from agentos.domain.errors import ConflictError, NotFoundError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


class ApprovalApplicationService:
    """审批单查询与决策。"""

    def __init__(self, *, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def list_pending(self, *, tenant_id: str, task_id: uuid.UUID) -> list[Approval]:
        async with self._uow_factory() as uow:
            return await uow.approvals.list_pending_by_task(task_id, tenant_id)

    async def get(self, *, tenant_id: str, approval_id: uuid.UUID) -> Approval:
        async with self._uow_factory() as uow:
            approval = await uow.approvals.get(approval_id, tenant_id)
        if approval is None:
            raise NotFoundError("Approval", str(approval_id))
        return approval

    async def decide(
        self,
        *,
        tenant_id: str,
        approval_id: uuid.UUID,
        approved: bool,
        decided_by: str,
        reason: str = "",
    ) -> Approval:
        """批准或拒绝；已终态抛 ConflictError（409）。"""
        if not decided_by.strip():
            raise ConflictError("缺少决策人身份，无法记录审批结果")
        async with self._uow_factory() as uow:
            approval = await uow.approvals.get(approval_id, tenant_id)
            if approval is None:
                raise NotFoundError("Approval", str(approval_id))
            try:
                decided = (
                    approval.approve(decided_by=decided_by, reason=reason)
                    if approved
                    else approval.reject(decided_by=decided_by, reason=reason)
                )
            except ApprovalAlreadyTerminalError as exc:
                raise ConflictError(str(exc)) from exc
            await uow.approvals.save(decided)
            await uow.commit()
        return decided
