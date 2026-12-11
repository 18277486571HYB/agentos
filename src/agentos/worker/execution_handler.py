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
import contextlib
import logging
import uuid
from collections.abc import Callable

from agentos.application.execution_backends.base import ExecutionBackend, ExecutionResult
from agentos.application.ports.execution import ExecutionArtifactStore
from agentos.domain.artifact import ArtifactType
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

# 完成通知 topic：与消费端（agentos.execution.completed）一致。
EXECUTION_COMPLETED_TOPIC = "agentos.execution.completed"

# 内联结果字符上限：超出时落盘 Artifact，仅把 result_ref 写入 executions 表，
# 避免单条大结果膨胀 PostgreSQL JSONB 与 TOAST。
_MAX_INLINE_RESULT_CHARS = 32_000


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
        process_backend: ExecutionBackend | None = None,
        artifact_store: ExecutionArtifactStore | None = None,
        max_inline_result_chars: int = _MAX_INLINE_RESULT_CHARS,
    ) -> None:
        self._worker_id = worker_id
        self._uow_factory = uow_factory
        self._lease_repo = lease_repo
        self._backends: dict[ExecutionMode, ExecutionBackend] = {
            ExecutionMode.ASYNC: inline_backend,
            ExecutionMode.INLINE: inline_backend,
            ExecutionMode.THREAD: thread_backend,
        }
        if process_backend is not None:
            self._backends[ExecutionMode.PROCESS] = process_backend
        self._artifact_store = artifact_store
        self._max_inline_result_chars = max_inline_result_chars

    async def handle(self, message: ExecutionMessage) -> None:
        """处理一条 Execution 消息；未知动作 skip。

        整个处理包裹在消息租户的数据库作用域内：租约池与 UoW 按当前租户
        路由（多库部署），RLS 注入 app.tenant_id。与 TaskHandler.handle
        同款包裹。
        """
        from agentos.domain.trace_context import trace_scope
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        with trace_scope(message.trace_id or message.message_id), tenant_scope(message.tenant_id):
            if message.action == ExecutionAction.EXECUTE_EXECUTION:
                await self._handle_execute(message)
            elif message.action == ExecutionAction.CANCEL_EXECUTION:
                await self._handle_cancel(message)
            else:
                LOGGER.warning(
                    "未知 ExecutionAction，跳过消息",
                    extra={
                        "action": str(message.action),
                        "execution_id": message.execution_id,
                    },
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
            await self._release_quietly(execution)
            return

        cancel_event = asyncio.Event()
        lease_lost_event = asyncio.Event()
        renew_task: asyncio.Task[None] | None = None
        result: ExecutionResult | None = None
        failure_reason: str | None = None
        timed_out = False
        lease_lost = False
        try:
            renew_task = asyncio.create_task(
                self._renew_loop(
                    execution_id=execution_id,
                    tenant_id=execution.tenant_id,
                    fencing_token=execution.fencing_token,
                    cancel_event=cancel_event,
                    lease_lost_event=lease_lost_event,
                )
            )
            try:
                result = await self._run_backend(
                    backend,
                    execution,
                    cancel_event=cancel_event,
                    lease_lost_event=lease_lost_event,
                )
            except ExecutionLeaseLostError:
                lease_lost = True
                raise
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                failure_reason = "执行超时"
                timed_out = True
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
            # 租约被接管：静默停止，禁止再写状态，也不释放（租约归新持有者）。
            LOGGER.error(
                "Execution 租约已被接管，立即停止",
                extra={"execution_id": message.execution_id, "worker_id": self._worker_id},
            )
            return

        if failure_reason is not None:
            await self._fail_with(execution, error=failure_reason, timed_out=timed_out)
            await self._release_quietly(execution)
            return
        if result is None:
            await self._fail_with(execution, error="backend 未返回结果")
            await self._release_quietly(execution)
            return

        await self._succeed(execution, result)
        await self._release_quietly(execution)

    async def _release_quietly(self, execution: Execution) -> None:
        """执行结束后释放租约（失败静默——TTL 兜底过期，Recovery 可接管）。"""
        try:
            await self._lease_repo.release(
                execution_id=execution.id,
                worker_id=self._worker_id,
                fencing_token=execution.fencing_token,
            )
        except Exception:
            LOGGER.warning(
                "Execution 租约释放失败，等待 TTL 过期",
                extra={"execution_id": str(execution.id)},
                exc_info=True,
            )

    async def _claim(self, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        """原子领取 QUEUED 执行并获取租约；非 QUEUED 返回 None。

        领取在 tenant_scope 内执行（调用方 handle 负责包裹）：租约池按
        当前租户上下文路由到租户库，UoW 注入 app.tenant_id。
        """
        lease = await self._lease_repo.acquire(
            execution_id=execution_id,
            tenant_id=tenant_id,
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

    async def _run_backend(
        self,
        backend: ExecutionBackend,
        execution: Execution,
        *,
        cancel_event: asyncio.Event,
        lease_lost_event: asyncio.Event,
    ) -> ExecutionResult:
        """执行 backend 并与取消信号赛跑：租约丢失时立即停止等待。

        只是不再等待执行协程（asyncio 取消会传播到 await 点），不是硬终止：
        thread 模式下线程仍可能跑完，但结果不会再写入（fencing 已失权）。
        没有这条竞争路径时，续租失败要等工具自然结束才发现执行权已丢。
        """
        execute_task = asyncio.create_task(backend.execute(execution))
        cancel_task = asyncio.create_task(cancel_event.wait())
        try:
            done, _ = await asyncio.wait(
                {execute_task, cancel_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if execute_task in done:
                return execute_task.result()
            execute_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await execute_task
            if lease_lost_event.is_set():
                raise ExecutionLeaseLostError("Execution 租约已丢失，停止执行")
            raise asyncio.CancelledError
        finally:
            cancel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await cancel_task

    async def _renew_loop(
        self,
        *,
        execution_id: uuid.UUID,
        tenant_id: str,
        fencing_token: int,
        cancel_event: asyncio.Event,
        lease_lost_event: asyncio.Event,
    ) -> None:
        """后台续租 + 心跳；失败（含过期）立即置位 cancel_event 并退出。

        续租（租约表）与心跳（executions.heartbeat_at，Recovery 扫描依据）
        是两个独立写入；心跳失败只记日志不停止执行（Recovery 按心跳过期
        判定，短暂失败下轮补上）。
        """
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
                # 先置丢失标记再置取消事件：主协程据此区分「失权」与普通取消。
                lease_lost_event.set()
                cancel_event.set()
                raise
            except Exception:
                LOGGER.warning(
                    "Execution 续租异常，下次重试",
                    extra={"execution_id": str(execution_id)},
                    exc_info=True,
                )
            try:
                uow = self._uow_factory()
                async with uow as u:
                    await u.executions.heartbeat(execution_id, tenant_id)
                    await u.commit()
            except Exception:
                LOGGER.warning(
                    "Execution 心跳更新失败，下轮补上",
                    extra={"execution_id": str(execution_id)},
                    exc_info=True,
                )

    async def _succeed(self, execution: Execution, result: ExecutionResult) -> None:
        """fenced 写 SUCCEEDED 终态 + Operation SUCCESS + 完成通知（同事务）。

        expected_status 接受 RUNNING 与 CANCEL_REQUESTED：取消请求已发出但
        工具先行完成时结果仍有效（领域状态机允许 cancel_requested→succeeded）。
        超长结果在开启终态写事务之前写入 Artifact，避免大体积 JSONB 写放大。
        """
        result_payload: dict[str, object] | None = (
            {"output": result.output} if result.output else None
        )
        result_ref = result.result_ref
        if (
            result_ref is None
            and self._artifact_store is not None
            and len(result.output) > self._max_inline_result_chars
        ):
            try:
                artifact = await self._artifact_store.write_bytes(
                    tenant_id=execution.tenant_id,
                    task_id=execution.task_id,
                    run_id=execution.run_id,
                    display_name=f"execution-{execution.id}.txt",
                    content=result.output.encode("utf-8"),
                    mime_type="text/plain; charset=utf-8",
                    artifact_type=ArtifactType.TOOL_OUTPUT,
                    metadata={
                        "source": "durable_execution_result",
                        "execution_id": str(execution.id),
                        "tool_name": execution.tool_name,
                        "tool_call_id": execution.tool_call_id,
                    },
                )
                result_payload = None
                result_ref = str(artifact.id)
                LOGGER.info(
                    "Execution 大结果已转存 Artifact",
                    extra={
                        "execution_id": str(execution.id),
                        "artifact_id": result_ref,
                        "output_chars": len(result.output),
                    },
                )
            except Exception:
                LOGGER.warning(
                    "Execution 大结果写入 Artifact 失败，回落内联 JSONB 保存",
                    extra={
                        "execution_id": str(execution.id),
                        "output_chars": len(result.output),
                    },
                    exc_info=True,
                )

        succeeded = execution.mark_succeeded(
            result=result_payload,
            result_ref=result_ref,
        )
        uow = self._uow_factory()
        async with uow as u:
            written = False
            for expected in (ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED):
                if await u.executions.save_status_fenced(
                    succeeded,
                    worker_id=self._worker_id,
                    fencing_token=execution.fencing_token,
                    expected_status=expected,
                ):
                    written = True
                    break
            if not written:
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
            await self._publish_completion(u, execution, execution.attempt)
            await u.commit()
        LOGGER.info(
            "Execution 已完成",
            extra={"execution_id": str(execution.id), "tool_name": execution.tool_name},
        )

    async def _publish_completion(
        self, uow: UnitOfWork, execution: Execution, attempt: int
    ) -> None:
        """发布完成通知（同一事务内写 Outbox）。

        完成通知不依赖注入的 publisher——ExecutionService.submit 之后
        Agent 侧全靠它驱动恢复，缺失即 Task 永久挂起，因此直接写 Outbox
        （Outbox 本身就是同事务提交的可靠投递，无需额外回调抽象）。
        """
        message = ExecutionMessage.for_completed(
            tenant_id=execution.tenant_id,
            execution_id=str(execution.id),
            task_id=str(execution.task_id),
            attempt=attempt,
        )
        await uow.outbox.publish(
            topic=EXECUTION_COMPLETED_TOPIC,
            payload=message.to_bytes(),
            idempotency_key=message.idempotency_key,
            tenant_id=execution.tenant_id,
        )

    async def _fail_with(
        self, execution: Execution, *, error: str, timed_out: bool = False
    ) -> None:
        """fenced 写 FAILED/TIMED_OUT 终态 + Operation FAILED + 完成通知（同事务）。

        失败同样要通知：Agent 挂起等待的是「批次全部进入可处理终态」，
        失败的 Execution 不发通知会让 Task 永久卡在 WAITING_EXECUTION。
        超时与失败分开落库：TIMED_OUT 是「执行超过上限」的事实，重试策略
        与人工核查的口径不同，不能都压成 FAILED。
        """
        failed = (
            execution.mark_timed_out(error=error)
            if timed_out
            else execution.mark_failed(error=error)
        )
        uow = self._uow_factory()
        async with uow as u:
            written = False
            for expected in (ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED):
                if await u.executions.save_status_fenced(
                    failed,
                    worker_id=self._worker_id,
                    fencing_token=execution.fencing_token,
                    expected_status=expected,
                ):
                    written = True
                    break
            if not written:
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
            await self._publish_completion(u, execution, execution.attempt)
            await u.commit()

    # ── 取消 ────────────────────────────────────────────────────────────

    async def _handle_cancel(self, message: ExecutionMessage) -> None:
        """处理取消请求：通知 backend 后按确认结果收敛终态。

        backend.cancel 返回 True（后端确认已停止）才迁移 CANCELLED；
        返回 False（thread 不可硬终止、inline 无句柄）时如实保持
        CANCEL_REQUESTED——不伪造终态。真实收敛路径：
        - 工具先行完成：_handle_execute 的 fenced 写按 CANCEL_REQUESTED
          兜底接受（结果有效），并发完成通知；
        - 一直没停：ExecutionRecoveryScanner 发现心跳过期后按模式处置。
        """
        execution_id = uuid.UUID(message.execution_id)
        uow = self._uow_factory()
        async with uow as u:
            execution = await u.executions.get(execution_id, message.tenant_id)
        if execution is None or execution.status != ExecutionStatus.CANCEL_REQUESTED:
            return

        backend = self._backends.get(execution.mode)
        confirmed = False
        if backend is not None:
            confirmed = await backend.cancel(execution_id)
        if not confirmed:
            LOGGER.info(
                "backend 无法确认停止，保持 CANCEL_REQUESTED 等待真实收敛",
                extra={"execution_id": message.execution_id, "mode": execution.mode.value},
            )
            return

        cancelled = execution.mark_cancelled()
        uow2 = self._uow_factory()
        async with uow2 as u2:
            if await u2.executions.save_status_cas(
                cancelled, expected_status=ExecutionStatus.CANCEL_REQUESTED
            ):
                # 取消同样是可处理终态：账本同事务收敛 + 发完成通知驱动 Agent 恢复。
                from agentos.application.execution_service import (
                    resolve_operation_if_pending,
                )

                await resolve_operation_if_pending(
                    u2, cancelled.operation_id, cancelled.tenant_id, "执行已取消"
                )
                await self._publish_completion(u2, cancelled, cancelled.attempt)
                await u2.commit()
                LOGGER.info(
                    "Execution 已取消",
                    extra={"execution_id": message.execution_id},
                )
