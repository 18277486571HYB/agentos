"""ExecutionCompletionHandler：把完成的 Execution 转换为 Agent Task 恢复请求。

只负责「完成 → 恢复」，不重新执行工具、不跑模型推理：
1. 消费 execution.completed 消息；
2. 读取 Execution 确认已进入可处理终态（SUCCEEDED/FAILED/TIMED_OUT/CANCELLED）；
3. 确认 Task 仍处于 WAITING_EXECUTION；
4. 确认该 Task 的全部 Execution 都已不在等待集合（多长工具批次：全部完成
   才恢复，避免提前恢复导致模型看到残缺结果）；
5. bump generation（CAS）+ Outbox 重投 EXECUTE——与审批恢复共用同一代次
   机制，CAS 未命中说明任务已被取消/恢复，消息幂等跳过。

UNKNOWN / cancel_requested 不触发恢复：UNKNOWN 须核查，cancel_requested
尚未确认停止。消息重复投递天然幂等（generation bump 后旧消息 CAS 不命中）。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable

from agentos.domain.execution import ExecutionStatus
from agentos.domain.ports import UnitOfWork
from agentos.domain.task import TaskStatus
from agentos.worker.message import ExecutionMessage, TaskMessage

LOGGER = logging.getLogger(__name__)

# 可触发恢复的 Execution 终态集合。UNKNOWN 不在其中：结果不确定时禁止
# 让 Agent 继续推理（会基于残缺信息编造），由 Execution Recovery 核查。
_RESUMABLE_EXECUTION_STATUSES: frozenset[ExecutionStatus] = frozenset(
    {
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.TIMED_OUT,
        ExecutionStatus.CANCELLED,
    }
)


class ExecutionCompletionHandler:
    """消费 execution.completed 消息，恢复等待执行的 Task。"""

    def __init__(self, uow_factory: Callable[[], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def handle(self, message: ExecutionMessage) -> None:
        """处理一条完成通知；只处理 EXECUTE_EXECUTION 动作携带的完成语义。

        必须在消息租户的作用域内读取：executions 表有 RLS，且注入 app.tenant_id
        是 fail-closed 的——不包作用域时查询恒为空，通知会被当成「Execution
        不存在」ACK 掉，跨 Worker 的即时恢复链路静默失效（只能等 sweeper 兜底）。
        """
        from agentos.domain.trace_context import trace_scope
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        with trace_scope(message.trace_id or message.message_id), tenant_scope(message.tenant_id):
            await self._handle_in_scope(message)

    async def _handle_in_scope(self, message: ExecutionMessage) -> None:
        execution_id = message.execution_id
        tenant_id = message.tenant_id
        uow = self._uow_factory()
        async with uow as u:
            execution = await u.executions.get(uuid.UUID(execution_id), tenant_id)
            if execution is None:
                LOGGER.warning(
                    "完成通知指向不存在的 Execution，跳过",
                    extra={"execution_id": execution_id, "tenant_id": tenant_id},
                )
                return
            if execution.status not in _RESUMABLE_EXECUTION_STATUSES:
                # UNKNOWN / cancel_requested / queued / running：不触发恢复。
                LOGGER.info(
                    "Execution 尚不可恢复，跳过完成通知",
                    extra={
                        "execution_id": execution_id,
                        "status": execution.status.value,
                    },
                )
                return
            task = await u.tasks.get(execution.task_id, tenant_id)
            if task is None or task.status != TaskStatus.WAITING_EXECUTION:
                # 已被取消 / 已恢复 / 从未挂起：消息幂等跳过。
                return

            # 批次完整性：Task 的全部 Execution 与等待中的 Sub-Agent 都不在等待集合才恢复。
            pending = await u.executions.list_pending_by_task(tenant_id, execution.task_id)
            if pending:
                LOGGER.info(
                    "同任务仍有等待中的 Execution，暂不恢复",
                    extra={
                        "task_id": str(execution.task_id),
                        "pending_count": len(pending),
                        "pending_ids": [str(e.id) for e in pending[:5]],
                    },
                )
                return
            subagents = getattr(u, "subagents", None)
            if subagents is not None:
                pending_subs = await subagents.list_awaiting_by_parent_task(
                    tenant_id, execution.task_id
                )
                if pending_subs:
                    LOGGER.info(
                        "同任务仍有等待中的 Sub-Agent，暂不恢复",
                        extra={
                            "task_id": str(execution.task_id),
                            "pending_subagents": len(pending_subs),
                        },
                    )
                    return

            # CAS bump generation + 同事务重投 EXECUTE（与审批恢复同机制）。
            claim = await u.tasks.bump_generation_for_resume(execution.task_id, tenant_id)
            if claim is None:
                LOGGER.info(
                    "任务不在等待执行状态，跳过恢复（已取消或已恢复）",
                    extra={
                        "task_id": str(execution.task_id),
                        "tenant_id": tenant_id,
                    },
                )
                return
            resume_message = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(claim.task_id),
                session_id=str(claim.session_id),
                generation=claim.generation,
            )
            await u.outbox.publish(
                topic="agentos.tasks",
                payload=resume_message.to_bytes(),
                idempotency_key=resume_message.idempotency_key,
                tenant_id=tenant_id,
            )
            await u.commit()

        LOGGER.info(
            "Execution 完成，任务已恢复重投",
            extra={
                "execution_id": execution_id,
                "task_id": str(execution.task_id),
                "generation": claim.generation,
            },
        )
