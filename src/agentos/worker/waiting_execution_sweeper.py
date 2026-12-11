"""WaitingExecutionSweeper：WAITING_EXECUTION 任务的 liveness 兜底扫描。

waiting_execution 有意排除在 RecoveryScanner 候选之外（恢复靠 Execution 完成
通知驱动），但通知链路一旦中断，任务就会永久挂起。本扫描器是这条链路的
唯一兜底，覆盖三类泄漏：

1. **完成通知丢失 / 竞态**：任务的 Execution 全部进入终态，但 Task 仍停在
   waiting_execution（完成通知早于挂起标记、消息被 ACK 后丢失、恢复消息
   撞上未释放的 Task lease 被丢弃）→ 代次 +1 重投 EXECUTE。
2. **调度消息丢失**：Execution 停在 QUEUED 且超过阈值（Outbox 进 DLQ、
   relay 漏发）→ 用独立幂等键重发执行消息；消费侧领取是原子 CAS，重复
   发送安全。
3. **结果不确定**：Execution 为 UNKNOWN（禁止盲重试）→ 任务明确失败并
   写失败事件，绝不静默恢复让模型基于残缺结果继续推理。

扫描范围只含「挂起超过阈值」的任务：正常等待中的批次不受影响。
多库部署与 RecoveryScanner / ApprovalExpirySweeper 同款扇出模式。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.execution import ExecutionStatus
from agentos.domain.ports import UnitOfWork
from agentos.domain.session import SessionStatus
from agentos.domain.task import TaskStatus
from agentos.worker.message import ExecutionMessage, TaskMessage

LOGGER = logging.getLogger(__name__)

UowFactory = Callable[[], UnitOfWork]


class WaitingExecutionSweeper:
    """等待执行任务的兜底扫描器。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        pool: asyncpg.Pool,
        scan_pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
        scan_interval_seconds: float = 60.0,
        stale_after_seconds: int = 120,
        queued_stale_seconds: int = 120,
        batch_size: int = 100,
    ) -> None:
        # 单库扫描走控制库（BYPASSRLS，跨租户可见）；与 RecoveryScanner 同款。
        self._scan_uow_factory: UowFactory = uow_factory
        self._pool = pool
        self._scan_pools_provider = scan_pools_provider
        self._scan_interval = scan_interval_seconds
        self._stale_after = stale_after_seconds
        self._queued_stale = queued_stale_seconds
        self._batch_size = batch_size
        self._running = False

    def stop(self) -> None:
        """请求停止；当前轮次结束后退出。"""
        self._running = False

    async def run_forever(self) -> None:
        """持续扫描，直到收到停止信号。"""
        self._running = True
        LOGGER.info("WaitingExecutionSweeper 启动，scan_interval=%.0fs", self._scan_interval)
        while self._running:
            try:
                await self._scan_once()
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("WaitingExecutionSweeper 单轮扫描异常")
            try:
                await asyncio.sleep(self._scan_interval)
            except asyncio.CancelledError:
                break
        LOGGER.info("WaitingExecutionSweeper 已停止")

    async def _scan_once(self) -> None:
        now = datetime.now(UTC)
        before = now - timedelta(seconds=self._stale_after)
        if self._scan_pools_provider is None:
            await self._scan_in_uow(self._scan_uow_factory, before)
            return
        pools = await self._scan_pools_provider()
        for pool in pools or [self._pool]:
            try:
                await self._scan_in_uow(_pool_uow_factory(pool), before)
            except Exception:
                LOGGER.exception("WaitingExecutionSweeper 单库扫描异常，跳过该库")

    async def _scan_in_uow(self, uow_factory: UowFactory, before: datetime) -> None:
        """单库内一轮：列出挂起超阈值任务，逐条判定恢复/失败。"""
        async with uow_factory() as u:
            claims = await u.tasks.list_waiting_execution(before=before, limit=self._batch_size)
        if not claims:
            return
        LOGGER.info("发现 %d 个挂起超时的等待执行任务", len(claims))
        for claim in claims:
            try:
                await self._inspect_one(uow_factory, claim)
            except Exception:
                LOGGER.exception(
                    "等待执行任务兜底扫描失败，下轮重试",
                    extra={"task_id": str(claim.task_id), "tenant_id": claim.tenant_id},
                )

    async def _inspect_one(self, uow_factory: UowFactory, claim: Any) -> None:
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        with tenant_scope(claim.tenant_id):
            async with uow_factory() as u:
                executions = await u.executions.list_by_task(claim.tenant_id, claim.task_id)
                subagents = getattr(u, "subagents", None)
                pending_subs = (
                    await subagents.list_awaiting_by_parent_task(claim.tenant_id, claim.task_id)
                    if subagents is not None
                    else []
                )
            if pending_subs:
                return
            pending = [e for e in executions if e.is_pending]
            if pending:
                await self._reschedule_stale_queued(uow_factory, pending)
                return
            if any(e.status == ExecutionStatus.UNKNOWN for e in executions):
                await self._fail_task(uow_factory, claim, "执行结果不确定，需人工核查")
                return
            await self._resume_task(uow_factory, claim)

    async def _reschedule_stale_queued(self, uow_factory: UowFactory, pending: list[Any]) -> None:
        """长期 QUEUED 的执行重发调度消息（Outbox 丢失兜底）。"""
        cutoff = datetime.now(UTC) - timedelta(seconds=self._queued_stale)
        for execution in pending:
            if execution.status != ExecutionStatus.QUEUED or execution.created_at > cutoff:
                continue
            # 独立幂等键：原调度消息的键已占用，重发用时间桶键，
            # 同一窗口内重复扫描不会堆积多条 Outbox。
            bucket = int(datetime.now(UTC).timestamp() // 300)
            message = ExecutionMessage.for_execute(
                tenant_id=execution.tenant_id,
                execution_id=str(execution.id),
                task_id=str(execution.task_id),
                attempt=execution.attempt,
                idempotency_key=(
                    f"execution:execute:resweep:{execution.id}:{execution.attempt}:{bucket}"
                ),
            )
            async with uow_factory() as u:
                await u.outbox.publish(
                    topic="agentos.executions",
                    payload=message.to_bytes(),
                    idempotency_key=message.idempotency_key,
                    tenant_id=execution.tenant_id,
                )
                await u.commit()
            LOGGER.warning(
                "排队超时的 Execution 已重发调度消息",
                extra={"execution_id": str(execution.id), "task_id": str(execution.task_id)},
            )

    async def _resume_task(self, uow_factory: UowFactory, claim: Any) -> None:
        """批次全部终态：代次 +1 并重投 EXECUTE（与完成通知同机制）。"""
        async with uow_factory() as u:
            bumped = await u.tasks.bump_generation_for_resume(claim.task_id, claim.tenant_id)
            if bumped is None:
                return
            message = TaskMessage.for_execute(
                tenant_id=claim.tenant_id,
                task_id=str(claim.task_id),
                session_id=str(bumped.session_id),
                generation=bumped.generation,
            )
            await u.outbox.publish(
                topic="agentos.tasks",
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=claim.tenant_id,
            )
            await u.commit()
        LOGGER.info(
            "等待执行任务批次已全部终态，兜底恢复重投",
            extra={"task_id": str(claim.task_id), "generation": bumped.generation},
        )

    async def _fail_task(self, uow_factory: UowFactory, claim: Any, error: str) -> None:
        """结果不确定：任务明确失败（不恢复，禁止模型基于残缺结果推理）。"""
        async with uow_factory() as u:
            task = await u.tasks.get(claim.task_id, claim.tenant_id)
            if task is None or task.status != TaskStatus.WAITING_EXECUTION:
                return
            session = await u.sessions.get_for_update(task.session_id, claim.tenant_id)
            failed = task.with_status(TaskStatus.FAILED, error_message=error)
            await u.tasks.save(failed)
            await u.events.append(
                AgentEvent.create(
                    tenant_id=claim.tenant_id,
                    session_id=task.session_id,
                    event_type=EventType.TASK_FAILED,
                    task_id=claim.task_id,
                    payload={"error": error},
                )
            )
            if session is not None and session.status in (
                SessionStatus.RUNNING,
                SessionStatus.WAITING,
            ):
                await u.sessions.save(session.with_status(SessionStatus.IDLE))
            await u.commit()
        LOGGER.warning(
            "等待执行任务因结果不确定被标记失败",
            extra={"task_id": str(claim.task_id), "tenant_id": claim.tenant_id},
        )


def _pool_uow_factory(pool: asyncpg.Pool) -> UowFactory:
    """按显式池构建 UoW（多库扫描；控制面连接应具备 BYPASSRLS）。"""
    from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

    def factory() -> UnitOfWork:
        return PostgresUnitOfWork(pool)  # type: ignore[return-value]

    return factory
