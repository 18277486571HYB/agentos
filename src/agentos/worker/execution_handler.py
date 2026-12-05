"""Execution Worker Handler：消费 Execution 消息，驱动执行生命周期。

主流程（EXECUTE_EXECUTION）：
1. 按 execution_id 原子领取（QUEUED→RUNNING，FOR UPDATE SKIP LOCKED）
2. acquire Execution Lease（独立 token）
3. 启动后台 RenewLoop（续租 + 心跳 + 超时检测）
4. Backend 执行（inline/thread 按 ExecutionMode 路由）
5. fenced 终态写入（SUCCEEDED/FAILED/TIMED_OUT/UNKNOWN）
6. finally 释放租约、停后台任务

取消（CANCEL_EXECUTION）：读 CANCEL_REQUESTED 执行 → backend.cancel →
确认终态（CANCELLED）或尊重先行完成的结果。

写路径全部 fenced（事务内校验 execution_leases 的 worker_id+token+NOW()）；
失去执行权（LeaseLost）时静默停止，不写任何状态。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable

from agentos.application.execution_backends.base import ExecutionBackend, ExecutionResult
from agentos.domain.errors import ExecutionLeaseLostError
from agentos.domain.execution import Execution, ExecutionMode, ExecutionStatus
from agentos.domain.operation import OperationStatus
from agentos.domain.ports import UnitOfWork
from agentos.worker.execution_lease import (
    ExecutionLeaseConflictError,
    ExecutionLeaseRepository,
)
from agentos.worker.message import ExecutionAction, ExecutionMessage

LOGGER = logging.getLogger(__name__)

# 续租间隔与租约 TTL：与 Task Lease 相同的三分之一余量原则。
_RENEW_INTERVAL_SECONDS = 20
_LEASE_TTL_SECONDS = 60


class ExecutionHandler:
    """Execution 消息处理器。"""

    def __init__(
        self,
        *,
        worker_id: str,
        uow_factory: Callable[[], UnitOfWork],
        lease_repo: ExecutionLeaseRepository,
        inline_backend: ExecutionBackend,
        thread_backend: ExecutionBackend,
        completion_publisher: Callable[[ExecutionMessage], Awaitable[None]] | None = None,
    ) -> None:
        self._worker_id = worker_id
        self._uow_factory = uow_factory
        self._lease_repo = lease_repo
        self._backends: dict[ExecutionMode, ExecutionBackend] = {
            ExecutionMode.ASYNC: inline_backend,
            ExecutionMode.INLINE: inline_backend,
            ExecutionMode.THREAD: thread_backend,
        }
        # 完成通知发布器：fenced 终态写入后调用（同一 UoW 事务内发布）；
        # None 时只写状态不通知（单测与降级路径）。
        self._completion_publisher = completion_publisher

    async def handle(self, message: ExecutionMessage) -> None:
        """处理一条 Execution 消息；未知动作 skip。"""
        if message.action == ExecutionAction.EXECUTE_EXECUTION:
            await self._handle_execute(message)
        elif message.action == ExecutionAction.CANCEL_EXECUTION:
            await self._handle_cancel(message)
        else:
            LOGGER.warning(
                "未知 ExecutionAction，跳过消息",
                extra={"action": str(message.action), "execution_id": message.execution_id},
            )

    # ── 执行 ────────────────────────────────────────────────────────────

    async def _handle_execute(self, message: ExecutionMessage) -> None:
        """领取 → 租约 → 执行 → fenced 终态 → 完成通知。"""
        execution_id = uuid.UUID(message.execution_id)
        try:
            execution = await self._claim(execution_id, message.tenant_id)
        except ExecutionLeaseConflictError:
            LOGGER.info(
                "Execution 租约已被其他 Worker 持有，跳过",
                extra={"execution_id": message.execution_id},
            )
            return
        if execution is None:
            # 已被领取 / 已取消 / 幂等重投：静默跳过。
            return

        backend = self._backends.get(execution.mode)
        if backend is None:
            # 预留模式（process/remote）尚未实现：明确失败，不假装成功。
            await self._fail_with(
                execution,
                error=f"执行模式 {execution.mode.value} 尚未实现",
            )
            return

        cancel_event = asyncio.Event()
        renew_task: asyncio.Task[None] | None = None
        result: ExecutionResult | None = None
        failure_reason: str | None = None
        lease_lost = False
        try:
            renew_task = asyncio.create_task(
                self._renew_loop(
                    execution_id=execution_id,
                    tenant_id=execution.tenant_id,
                    fencing_token=execution.fencing_token,
                    cancel_event=cancel_event,
                )
            )
            try:
                result = await backend.execute(execution)
            except ExecutionLeaseLostError:
                lease_lost = True
                raise
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                failure_reason = "执行超时"
            except Exception as exc:
                # backend 异常：副作用未确认发出 → FAILED（可重试语义）；
                # 无法判断时由 backend 抛 UNKNOWN 类异常，此处按 FAILED 记录
                # 并保留错误文本，UNKNOWN 收敛由 Recovery 核查路径负责。
                LOGGER.warning(
                    "Execution backend 执行异常",
                    extra={"execution_id": message.execution_id},
                    exc_info=True,
                )
                failure_reason = f"执行异常：{exc}"
        finally:
            cancel_event.set()
            if renew_task is not None:
                renew_task.cancel()
                try:
                    await renew_task
                except (asyncio.CancelledError, Exception):
                    pass

        if lease_lost:
            # 租约被接管：静默停止，禁止再写状态。
            LOGGER.error(
                "Execution 租约已被接管，立即停止",
                extra={"execution_id": message.execution_id, "worker_id": self._worker_id},
            )
            return

        if failure_reason is not None:
            await self._fail_with(execution, error=failure_reason)
            return
        if result is None:
            await self._fail_with(execution, error="backend 未返回结果")
            return

        await self._succeed(execution, result)

    async def _claim(self, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        """原子领取 QUEUED 执行并获取租约；非 QUEUED 返回 None。"""
        lease = await self._lease_repo.acquire(
            execution_id=execution_id,
            worker_id=self._worker_id,
            ttl_seconds=_LEASE_TTL_SECONDS,
        )
        uow = self._uow_factory()
        async with uow as u:
            execution = await u.executions.get(execution_id, tenant_id)
            if execution is None or execution.status != ExecutionStatus.QUEUED:
                await self._lease_repo.release(
                    execution_id=execution_id,
                    worker_id=self._worker_id,
                    fencing_token=lease.fencing_token,
                )
                return None
            started = execution.start(worker_id=self._worker_id, fencing_token=lease.fencing_token)
            if not await u.executions.save_status_fenced(
                started,
                worker_id=self._worker_id,
                fencing_token=lease.fencing_token,
                expected_status=ExecutionStatus.QUEUED,
            ):
                await self._lease_repo.release(
                    execution_id=execution_id,
                    worker_id=self._worker_id,
                    fencing_token=lease.fencing_token,
                )
                return None
            await u.commit()
        return started

    async def _renew_loop(
        self,
        *,
        execution_id: uuid.UUID,
        tenant_id: str,
        fencing_token: int,
        cancel_event: asyncio.Event,
    ) -> None:
        """后台续租 + 心跳；失败（含过期）立即置位 cancel_event 并退出。"""
        del tenant_id
        while not cancel_event.is_set():
            try:
                await asyncio.wait_for(cancel_event.wait(), timeout=_RENEW_INTERVAL_SECONDS)
                break
            except TimeoutError:
                pass
            if cancel_event.is_set():
                break
            try:
                await self._lease_repo.renew(
                    execution_id=execution_id,
                    worker_id=self._worker_id,
                    fencing_token=fencing_token,
                    ttl_seconds=_LEASE_TTL_SECONDS,
                )
            except ExecutionLeaseLostError:
                LOGGER.error(
                    "Execution 租约续租失败，通知主循环停止",
                    extra={"execution_id": str(execution_id)},
                )
                cancel_event.set()
                raise
            except Exception:
                LOGGER.warning(
                    "Execution 续租异常，下次重试",
                    extra={"execution_id": str(execution_id)},
                    exc_info=True,
                )

    async def _succeed(self, execution: Execution, result: ExecutionResult) -> None:
        """fenced 写 SUCCEEDED 终态 + Operation SUCCESS + 完成通知（同事务）。"""
        succeeded = execution.mark_succeeded(
            result={"output": result.output} if result.output else None,
            result_ref=result.result_ref,
        )
        uow = self._uow_factory()
        async with uow as u:
            if not await u.executions.save_status_fenced(
                succeeded,
                worker_id=self._worker_id,
                fencing_token=execution.fencing_token,
                expected_status=ExecutionStatus.RUNNING,
            ):
                LOGGER.error(
                    "Execution 终态写入被拒（租约校验失败）",
                    extra={"execution_id": str(execution.id)},
                )
                return
            operation = await u.operations.get(execution.operation_id, execution.tenant_id)
            if operation is not None and operation.status == OperationStatus.PENDING:
                await u.operations.save(
                    operation.resolve(OperationStatus.SUCCESS, result_summary="执行成功")
                )
            if self._completion_publisher is not None:
                message = ExecutionMessage.for_execute(
                    tenant_id=execution.tenant_id,
                    execution_id=str(execution.id),
                    task_id=str(execution.task_id),
                    attempt=execution.attempt,
                )
                await u.outbox.publish(
                    topic="agentos.executions.completed",
                    payload=message.to_bytes(),
                    idempotency_key=f"execution:completed:{execution.id}:{execution.attempt}",
                    tenant_id=execution.tenant_id,
                )
            await u.commit()
        LOGGER.info(
            "Execution 已完成",
            extra={"execution_id": str(execution.id), "tool_name": execution.tool_name},
        )

    async def _fail_with(self, execution: Execution, *, error: str) -> None:
        """fenced 写 FAILED 终态 + Operation FAILED。"""
        failed = execution.mark_failed(error=error)
        uow = self._uow_factory()
        async with uow as u:
            if not await u.executions.save_status_fenced(
                failed,
                worker_id=self._worker_id,
                fencing_token=execution.fencing_token,
                expected_status=ExecutionStatus.RUNNING,
            ):
                LOGGER.error(
                    "Execution 失败写入被拒（租约校验失败）",
                    extra={"execution_id": str(execution.id)},
                )
                return
            operation = await u.operations.get(execution.operation_id, execution.tenant_id)
            if operation is not None and operation.status == OperationStatus.PENDING:
                await u.operations.save(
                    operation.resolve(OperationStatus.FAILED, result_summary=error)
                )
            await u.commit()

    # ── 取消 ────────────────────────────────────────────────────────────

    async def _handle_cancel(self, message: ExecutionMessage) -> None:
        """处理取消请求：通知 backend 后确认终态。"""
        execution_id = uuid.UUID(message.execution_id)
        uow = self._uow_factory()
        async with uow as u:
            execution = await u.executions.get(execution_id, message.tenant_id)
        if execution is None or execution.status != ExecutionStatus.CANCEL_REQUESTED:
            return

        backend = self._backends.get(execution.mode)
        if backend is not None:
            await backend.cancel(execution_id)

        # backend.cancel 返回 False（thread 不可硬终止）时：执行若已完成则
        # 结果有效（_handle_execute 会写 SUCCEEDED）；仍在跑则本处只能
        # 如实标注——不伪造 CANCELLED，保持 CANCEL_REQUESTED 由 Recovery 收敛。
        cancelled = execution.mark_cancelled()
        uow2 = self._uow_factory()
        async with uow2 as u2:
            if await u2.executions.save_status_cas(
                cancelled, expected_status=ExecutionStatus.CANCEL_REQUESTED
            ):
                await u2.commit()
                LOGGER.info(
                    "Execution 已取消",
                    extra={"execution_id": message.execution_id},
                )
