"""ExecutionRecoveryScanner：扫描过期 Execution，驱动本地任务重排队。

与 Task RecoveryScanner（worker/recovery.py）职责分离：
- Task Recovery 管 AgentRun 执行权（Task Lease 过期 → 重投 RECOVER）；
- 本扫描器管工具执行权（Execution Lease 过期 → 按 mode 分派恢复）。

恢复策略按执行模式区分（不能一刀切重置 QUEUED——副作用可能已发出）：
- inline / async / thread（本地执行，Worker 崩溃时副作用未发出的假设成立，
  因为副作用发生在本地函数体内）：requeue_stale 原子领取并 attempt+1 重排队，
  重新投递执行消息（幂等键带新 attempt）；
- attempt 用尽（requeue_stale 领取后仍超上限的行由调用方标记 FAILED）；
- process / remote（预留模式）：第一阶段只记日志供人工核查，不自动恢复——
  远端任务可能已接受请求，盲目重排队会重复提交副作用。
- UNKNOWN 保持核查语义，永不自动恢复。

单库模式跑控制池；多库模式按租户库扇出（复用 scan_pools_provider 模式）。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.execution import ExecutionMode, ExecutionStatus
from agentos.domain.operation import OperationStatus
from agentos.domain.ports import UnitOfWork
from agentos.worker.message import ExecutionMessage

LOGGER = logging.getLogger(__name__)

# 本地可幂等重试的执行模式。process/remote 副作用可能已发到外部系统，
# 不在本集合内（第一阶段它们也未实现，出现即记日志）。
_RETRYABLE_MODES: frozenset[ExecutionMode] = frozenset(
    {ExecutionMode.INLINE, ExecutionMode.ASYNC, ExecutionMode.THREAD}
)


class ExecutionRecoveryScanner:
    """扫描过期 Execution 并触发恢复的后台扫描器。"""

    def __init__(
        self,
        pool: asyncpg.Pool,
        uow_factory: Callable[[], UnitOfWork],
        *,
        scan_interval_seconds: float = 30.0,
        heartbeat_stale_seconds: int = 120,
        batch_size: int = 50,
        control_uow_factory: Callable[[], UnitOfWork] | None = None,
        scan_pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
    ) -> None:
        self._pool = pool
        self._uow_factory = uow_factory
        # 控制通道：跨租户扫描（list_stale_running 需绕过 RLS）。
        self._control_uow_factory = control_uow_factory or uow_factory
        self._scan_pools_provider = scan_pools_provider
        self._scan_interval = scan_interval_seconds
        self._heartbeat_stale_seconds = heartbeat_stale_seconds
        self._batch_size = batch_size
        self._running = False

    async def run_forever(self) -> None:
        """持续扫描，直到收到停止信号。"""
        self._running = True
        LOGGER.info("ExecutionRecoveryScanner 启动，scan_interval=%.0fs", self._scan_interval)
        while self._running:
            try:
                await self._scan_once()
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("ExecutionRecoveryScanner 单轮扫描异常")
            try:
                await asyncio.sleep(self._scan_interval)
            except asyncio.CancelledError:
                break
        LOGGER.info("ExecutionRecoveryScanner 已停止")

    def stop(self) -> None:
        """请求停止（优雅停机）。"""
        self._running = False

    async def _scan_once(self) -> None:
        """执行一轮恢复扫描。"""
        before = datetime.now(UTC) - timedelta(seconds=self._heartbeat_stale_seconds)
        if self._scan_pools_provider is not None:
            pools = await self._scan_pools_provider()
            for pool in pools:
                await self._scan_pool(pool, before)
        else:
            await self._scan_pool(self._pool, before)

    async def _scan_pool(self, pool: asyncpg.Pool, before: datetime) -> None:
        """扫描单个池（单库 = 主池；多库 = 各租户库）。"""
        stale: list[Any] = []
        uow = self._control_uow_factory()
        async with uow as u:
            stale = await u.executions.list_stale_running(before=before, limit=self._batch_size)
        if not stale:
            return
        LOGGER.info(
            "发现 %d 条心跳过期的 RUNNING Execution",
            len(stale),
            extra={"execution_ids": [str(e.id) for e in stale[:10]]},
        )
        for execution in stale:
            await self._recover_one(execution)

    async def _recover_one(self, execution: Any) -> None:
        """按执行模式恢复单条过期 Execution。

        重排队与消息发布在同一事务：requeue SQL 领取目标行（按 execution_id
        精确定位，FOR UPDATE SKIP LOCKED），未命中说明已被其他扫描器处理；
        命中即发布执行消息——重排队与调度原子生效，不会出现「已重置 QUEUED
        却无人发布消息」的卡死行。
        """
        if execution.mode not in _RETRYABLE_MODES:
            # 预留模式 / 远端任务：副作用可能已发出，禁止自动重排队。
            LOGGER.warning(
                "非本地执行模式的 Execution 心跳过期，转人工核查（不自动恢复）",
                extra={
                    "execution_id": str(execution.id),
                    "mode": execution.mode.value,
                    "tool_name": execution.tool_name,
                },
            )
            return
        if execution.status == ExecutionStatus.CANCEL_REQUESTED:
            # 取消请求发出后持有者死亡：本地执行随进程结束，取消事实成立。
            # 不收敛会让 Execution 永久停在取消中、Task 永久 waiting_execution。
            await self._converge_abandoned_cancel(execution)
            return
        if execution.attempt >= execution.max_attempts:
            # 重试次数用尽：先原子确认租约已过期再写 FAILED，防误杀活 Worker；
            # 执行已进入过 RUNNING，副作用可能已发出，账本必须记 UNKNOWN 而非 FAILED。
            # 失败终态同样发完成通知，驱动挂起的 Task 恢复。
            converged = False
            uow = self._uow_factory()
            async with uow as u:
                if await u.executions.save_status_if_lease_expired(
                    execution.mark_failed(error="执行重试次数已用尽"),
                    expected_status=ExecutionStatus.RUNNING,
                ):
                    from agentos.application.execution_service import (
                        resolve_operation_if_pending,
                    )

                    await resolve_operation_if_pending(
                        u,
                        execution.operation_id,
                        execution.tenant_id,
                        "执行重试次数已用尽（租约过期，副作用不确定）",
                        status=OperationStatus.UNKNOWN,
                    )
                    message = ExecutionMessage.for_completed(
                        tenant_id=execution.tenant_id,
                        execution_id=str(execution.id),
                        task_id=str(execution.task_id),
                        attempt=execution.attempt,
                    )
                    await u.outbox.publish(
                        topic="agentos.execution.completed",
                        payload=message.to_bytes(),
                        idempotency_key=message.idempotency_key,
                        tenant_id=execution.tenant_id,
                    )
                    await u.commit()
                    converged = True
            if converged:
                LOGGER.warning(
                    "Execution 重试次数已用尽，标记 FAILED（账本记 UNKNOWN）",
                    extra={"execution_id": str(execution.id), "attempt": execution.attempt},
                )
            return

        # 原子重排队 + 同事务发布执行消息（幂等键带新 attempt）。
        uow = self._uow_factory()
        async with uow as u:
            requeued = await u.executions.requeue_by_id(
                execution_id=execution.id, tenant_id=execution.tenant_id
            )
            if requeued is None:
                # 已被其他扫描器/Worker 处理（或 attempt 已在 SQL 侧耗尽）。
                return
            new_attempt = requeued.attempt
            message = ExecutionMessage.for_execute(
                tenant_id=execution.tenant_id,
                execution_id=str(execution.id),
                task_id=str(execution.task_id),
                attempt=new_attempt,
            )
            await u.outbox.publish(
                topic="agentos.executions",
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=execution.tenant_id,
            )
            await u.commit()
        LOGGER.info(
            "过期 Execution 已重排队（attempt=%d）",
            new_attempt,
            extra={"execution_id": str(execution.id)},
        )

    async def _converge_abandoned_cancel(self, execution: Any) -> None:
        """收敛「取消请求已发出、持有者已死亡」的执行：CANCEL_REQUESTED → CANCELLED。

        本地模式（inline/async/thread）的执行协程随 Worker 进程结束，
        取消事实成立；写终态、收敛账本、发完成通知同一事务，驱动 Task 恢复。
        CAS 未命中说明已被其他路径收敛，静默跳过。
        """
        cancelled = execution.mark_cancelled()
        uow = self._uow_factory()
        async with uow as u:
            if not await u.executions.save_status_if_lease_expired(
                cancelled, expected_status=ExecutionStatus.CANCEL_REQUESTED
            ):
                return
            from agentos.application.execution_service import resolve_operation_if_pending

            # 进入过 RUNNING 后持有者失联：副作用可能已发出，账本记 UNKNOWN。
            await resolve_operation_if_pending(
                u,
                execution.operation_id,
                execution.tenant_id,
                "执行已取消（持有者失联，副作用不确定）",
                status=OperationStatus.UNKNOWN,
            )
            message = ExecutionMessage.for_completed(
                tenant_id=execution.tenant_id,
                execution_id=str(execution.id),
                task_id=str(execution.task_id),
                attempt=execution.attempt,
            )
            await u.outbox.publish(
                topic="agentos.execution.completed",
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=execution.tenant_id,
            )
            await u.commit()
        LOGGER.info(
            "失联的取消中 Execution 已收敛为 CANCELLED",
            extra={"execution_id": str(execution.id)},
        )
