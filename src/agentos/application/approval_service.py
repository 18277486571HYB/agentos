"""ApprovalApplicationService：人工确认单的查询与决策。

规则：
- 这是一套**保留能力**：当前没有任何代码创建审批单。工具准入只由可见范围与
  用户授权决定（权限码 + 工具的角色/部门范围），与 ``risk_level`` 无关。
  审批单留给后续「与用户交互式确认」的流程接入；本服务届时只负责让人看见它
  并作出决定。
- 决策只接受 PENDING → APPROVED/REJECTED；已终态再决策返回 409。
- 决策人与理由写进审批单，同时作为审计信息保留。

已知边界：批准后不会自动续跑 —— 需要接入方自行在批准后重新提交任务。
自动续跑需要 Task 状态机与队列重排，尚未实现。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.domain.approval import Approval, ApprovalAlreadyTerminalError, ApprovalStatus
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.event import AgentEvent, EventType
from agentos.worker.message import TaskMessage

LOGGER = logging.getLogger(__name__)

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
            await self._append_decided_event(uow, decided)
            await self._publish_resume(uow, tenant_id=tenant_id, task_id=decided.task_id)
            await uow.commit()
        return decided

    async def expire_and_resume(self, *, tenant_id: str, approval_id: uuid.UUID) -> Approval:
        """把过期 PENDING 审批单迁移 EXPIRED 并重投任务（sweeper 过期驱动）。

        已被决策（竞态）时静默返回原状：决策路径已负责恢复。
        """
        async with self._uow_factory() as uow:
            approval = await uow.approvals.get(approval_id, tenant_id)
            if approval is None or approval.status is not ApprovalStatus.PENDING:
                # 不存在或已被决策（竞态）：决策路径已负责恢复，这里如实上抛/返回。
                if approval is None:
                    raise NotFoundError("Approval", str(approval_id))
                return approval
            try:
                expired = approval.expire()
            except ApprovalAlreadyTerminalError:
                return approval
            await uow.approvals.save(expired)
            await self._append_decided_event(uow, expired)
            await self._publish_resume(uow, tenant_id=tenant_id, task_id=expired.task_id)
            await uow.commit()
            LOGGER.info(
                "审批单已过期，任务重投",
                extra={"approval_id": str(approval_id), "tenant_id": tenant_id},
            )
            return expired

    async def resume_waiting_task(self, *, tenant_id: str, task_id: uuid.UUID) -> bool:
        """把 WAITING 任务重投执行（sweeper 兜底：等待中已无 PENDING 审批单）。

        返回是否实际重投；任务已不在 WAITING（竞态）时返回 False。
        """
        async with self._uow_factory() as uow:
            published = await self._publish_resume(uow, tenant_id=tenant_id, task_id=task_id)
            await uow.commit()
        return published

    async def _append_decided_event(self, uow: UnitOfWork, approval: Approval) -> None:
        """把决策事实写成事件：前端卡片靠它即时更新，SSE 依赖事件流回放。

        审批事件不进入全文索引（索引器只收用户/模型/工具内容类事件），
        因此不发布 EventIndexMessage。
        """
        session_raw = (approval.metadata or {}).get("session_id")
        if not session_raw:
            return
        try:
            session_id = uuid.UUID(str(session_raw))
        except ValueError:
            return
        event = AgentEvent.create(
            tenant_id=approval.tenant_id,
            session_id=session_id,
            event_type=EventType.APPROVAL_DECIDED,
            task_id=approval.task_id,
            correlation_id=approval.tool_call_id,
            payload={
                "approval_id": str(approval.id),
                "tool_call_id": approval.tool_call_id or "",
                "decision": approval.status.value,
                "decided_by": approval.decided_by or "",
                "reason": approval.decision_reason or "",
            },
        )
        await uow.events.append(event)

    async def _publish_resume(
        self,
        uow: UnitOfWork,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
    ) -> bool:
        """决策/过期后同事务重投：WAITING 任务代次 +1 并发 EXECUTE 消息。

        CAS status='waiting' 失败说明任务已不在等待（Worker 尚未翻转或已
        被取消）——决策事实保留，恢复由 sweeper 的兜底规则在下一轮完成。
        generation 进幂等键 execute:{task}:{gen}，避免与原始提交消息撞键。
        """
        claim = await uow.tasks.bump_generation_for_resume(task_id, tenant_id)
        if claim is None:
            LOGGER.info(
                "任务不在等待审批状态，跳过重投（由 sweeper 兜底）",
                extra={"task_id": str(task_id), "tenant_id": tenant_id},
            )
            return False
        message = TaskMessage.for_execute(
            tenant_id=tenant_id,
            task_id=str(task_id),
            session_id=str(claim.session_id),
            generation=claim.generation,
        )
        await uow.outbox.publish(
            topic="agentos.tasks",
            payload=message.to_bytes(),
            idempotency_key=message.idempotency_key,
            tenant_id=tenant_id,
        )
        return True
