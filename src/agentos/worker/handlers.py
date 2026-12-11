"""Worker Handler：从 Queue 消息恢复并执行 Task。

规则：
- Handler 只负责消息路由和状态编排，不复制任何领域规则。
- 所有业务逻辑通过应用服务（ApplicationService / AgentLoop）调用。
- 执行权校验分两层：acquire 以数据库 NOW() 判定接管；持久化事务内
  lock_task_lease 做 fencing 行锁，失去执行权的 Worker 无法提交写入。
- 后台 asyncio.Task 定时续租，续租失败（含租约已过期）立即置位取消标志。
- 跨进程取消的正路是 CANCEL_TASK 消息；低频状态轮询只兜消息丢失。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from agentos.domain.errors import ContextCompressionError, ExecutionLeaseLostError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.runtime_policy import RuntimePolicyError
from agentos.domain.session import SessionStatus
from agentos.domain.task import TaskStatus
from agentos.runtime.persistent_agent_loop import (
    PersistentAgentLoop,
    PersistentLoopRequest,
    PersistentLoopResult,
)
from agentos.worker.lease import Lease, LeaseConflictError, LeaseExpiredError, LeaseRepository
from agentos.worker.message import ExecutionMessage, TaskAction, TaskMessage

# ExecutionStatus 字面量：取消传播时 QUEUED 直接取消（无需后端确认），
# RUNNING 转取消请求并投递取消消息；CANCEL_REQUESTED 幂等跳过。
_EXC_QUEUED = "queued"
_EXC_RUNNING = "running"

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 续租间隔：租约 TTL 的三分之一，留出足够余量；TTL 60s 时每 20s 续租一次。
# 续租失败（含租约已过期）立即置位 cancel_event，Worker 马上停止写入。
_RENEW_INTERVAL_SECONDS = 20
_LEASE_TTL_SECONDS = 60
# 跨进程取消的兜底状态轮询：远慢于取消消息（即时），只兜消息丢失场景。
_STATUS_POLL_INTERVAL_SECONDS = 12.0


def _user_facing_error(exc: BaseException) -> str:
    """把异常换成可写进 TASK_FAILED 的安全文案。

    只有已知类型的错误才透出具体原因；未分类异常继续用泛化文案，避免把
    堆栈、SQL 或上游响应细节写进用户可见的失败信息。
    """
    if isinstance(exc, ContextCompressionError):
        return exc.user_message
    if isinstance(exc, RuntimePolicyError):
        return f"Session 运行配置无效：{exc}"
    return "执行异常，详见日志"


class TaskHandler:
    """处理单条 TaskMessage 的 Handler。

    使用方式：
        handler = TaskHandler(
            worker_id=...,
            lease_repo=...,
            uow_factory=...,
            loop_runner_factory=...,
        )
        await handler.handle(message)

    loop_runner_factory 返回 PersistentAgentLoop 实例（来自 runtime/persistent_agent_loop.py），
    由 Worker runner.py 在启动时注入真实实现，不使用 stub。
    """

    def __init__(
        self,
        worker_id: str,
        lease_repo: LeaseRepository,
        uow_factory: Callable[[], UnitOfWork],
        loop_runner_factory: Callable[[], PersistentAgentLoop],
    ) -> None:
        self._worker_id = worker_id
        self._lease_repo = lease_repo
        self._uow_factory = uow_factory
        self._loop_runner_factory = loop_runner_factory
        self._active_cancel_events: dict[uuid.UUID, asyncio.Event] = {}
        self._active_tasks_lock = asyncio.Lock()

    async def _register_active_task(self, task_id: uuid.UUID, cancel_event: asyncio.Event) -> None:
        async with self._active_tasks_lock:
            self._active_cancel_events[task_id] = cancel_event

    async def _unregister_active_task(self, task_id: uuid.UUID) -> None:
        async with self._active_tasks_lock:
            self._active_cancel_events.pop(task_id, None)

    async def _signal_cancel(self, task_id: uuid.UUID) -> None:
        async with self._active_tasks_lock:
            cancel_event = self._active_cancel_events.get(task_id)
            if cancel_event is not None:
                cancel_event.set()

    async def handle(self, message: TaskMessage) -> None:
        """处理一条消息；路由到对应的动作处理器。

        整个处理过程包裹在消息租户的数据库作用域内：后续所有 UoW 事务
        自动注入 app.tenant_id（RLS 行级安全），续租等子任务继承该上下文。
        """
        from agentos.domain.trace_context import trace_scope
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        action = message.action
        with trace_scope(message.trace_id or message.message_id), tenant_scope(message.tenant_id):
            LOGGER.info(
                "TaskHandler 收到消息",
                extra={
                    "action": action,
                    "task_id": message.task_id,
                    "tenant_id": message.tenant_id,
                },
            )
            if action == TaskAction.EXECUTE_TASK:
                await self._handle_execute(message)
            elif action == TaskAction.CANCEL_TASK:
                await self._handle_cancel(message)
            elif action == TaskAction.RECOVER_TASK:
                await self._handle_recover(message)
            else:
                # 未知 action 采用 skip 策略，不抛错
                LOGGER.warning(
                    "未知 TaskAction，跳过消息",
                    extra={"action": action, "task_id": message.task_id},
                )

    async def _handle_execute(self, message: TaskMessage) -> None:
        """执行 Task：获取租约 → 运行 AgentLoop → 更新状态 → 释放租约。"""
        task_id = uuid.UUID(message.task_id)
        tenant_id = message.tenant_id

        # 1. 获取排他性租约
        try:
            lease = await self._lease_repo.acquire(
                task_id=task_id,
                worker_id=self._worker_id,
                ttl_seconds=_LEASE_TTL_SECONDS,
            )
        except LeaseConflictError:
            LOGGER.info(
                "Task 租约已被其他 Worker 持有，跳过执行",
                extra={"task_id": message.task_id},
            )
            return

        # 2. 注册活动 Task，使同进程取消消息可以立即打断执行
        cancel_event = asyncio.Event()
        renew_task: asyncio.Task[None] | None = None
        status_watch_task: asyncio.Task[None] | None = None
        task = None
        try:
            # acquire 刚在事务内以 NOW() 判定接管成功，此时租约必然有效；
            # 后续执行权校验统一由持久化事务内的 lock_task_lease 承担，
            # 这里不再做一次独立的 assert_current 往返。
            await self._register_active_task(task_id, cancel_event)
            renew_task = asyncio.create_task(
                self._renew_loop(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    fencing_token=lease.fencing_token,
                    cancel_event=cancel_event,
                )
            )
            status_watch_task = asyncio.create_task(
                self._status_watch_loop(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    cancel_event=cancel_event,
                )
            )
            # 3. 标记 Task 为 RUNNING（与 TASK_STARTED 事件同事务）
            uow = self._uow_factory()
            async with uow as u:
                task = await u.tasks.get(task_id, tenant_id)
                if task is None or task.is_terminal:
                    LOGGER.info(
                        "Task 不存在或已终态，跳过执行",
                        extra={"task_id": message.task_id},
                    )
                    return

                session = await u.sessions.get_for_update(task.session_id, tenant_id)
                if session is None:
                    LOGGER.warning(
                        "Task 执行时找不到 Session，跳过执行",
                        extra={"task_id": message.task_id},
                    )
                    return
                task = await u.tasks.get(task_id, tenant_id)
                if task is None or task.is_terminal:
                    return
                if session.status == SessionStatus.WAITING:
                    # 审批通过/Execution 完成后重投续跑：Session 与 Task 一起
                    # 回到 RUNNING（Task 侧 WAITING_EXECUTION 由 save_fenced
                    # 的 expected_status CAS 保护）。
                    await u.sessions.save(session.with_status(SessionStatus.RUNNING))

                if not await u.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
                running_task = task.with_status(
                    TaskStatus.RUNNING,
                    lease_id=str(lease.fencing_token),
                )
                if not await u.tasks.save_fenced(
                    running_task,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                    expected_status=task.status,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")

                event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=task.session_id,
                    event_type=EventType.TASK_STARTED,
                    task_id=task_id,
                )
                await u.events.append(event)
                await u.commit()

            # 4. 运行持久化 AgentLoop，由工厂注入生产实现
            agent_loop: PersistentAgentLoop = self._loop_runner_factory()
            result: PersistentLoopResult = await agent_loop.run(
                PersistentLoopRequest(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    session_id=task.session_id,
                    input_message=task.input_message,
                    cancel_event=cancel_event,
                    # 执行权校验只落在两个地方：RenewLoop 的周期续租（失去
                    # 执行权即置位 cancel_event），以及每个持久化事务内部的
                    # lock_task_lease（fencing 行锁）。Loop 不再在写路径前
                    # 额外做独立的 assert_current 往返。
                    lease_worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                    attachments=_decode_inline_attachments(message.payload),
                )
            )

            # Agent Loop can return a structured dependency failure without raising.
            # Preserve that outcome instead of exposing it as a successful empty task.
            if result.finish_reason == "waiting_approval":
                # 高危工具等待人工审批：Task/Session 转 WAITING（fenced），
                # finally 统一释放 lease；决策/超时后任务重投恢复执行。
                await self._mark_waiting_for_approval(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    lease=lease,
                )
                return
            if result.finish_reason == "waiting_execution":
                # durable 工具已提交 Execution：Task/Session 转 WAITING_EXECUTION
                # （fenced），finally 统一释放 lease；Execution Worker 完成后由
                # Completion Handler 恢复任务，不经 RecoveryScanner（候选排除）。
                await self._mark_waiting_for_execution(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    lease=lease,
                )
                return
            if result.finish_reason == "cancelled":
                await self._mark_cancelled(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    lease=lease,
                )
                return
            if result.finish_reason != "stop" or result.error_message:
                await self._mark_failed(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    error=result.error_message or f"Agent Loop 结束原因：{result.finish_reason}",
                    lease=lease,
                )
                return

            # 5. 记录完成状态
            uow2 = self._uow_factory()
            async with uow2 as u2:
                session = await u2.sessions.get_for_update(task.session_id, tenant_id)
                if session is None:
                    raise RuntimeError("Task 完成时找不到 Session")
                if not await u2.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
                finished = running_task.with_status(
                    TaskStatus.COMPLETED,
                    output_message=result.final_output,
                )
                if not await u2.tasks.save_fenced(
                    finished,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                    expected_status=TaskStatus.RUNNING,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")

                done_event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=task.session_id,
                    event_type=EventType.TASK_COMPLETED,
                    task_id=task_id,
                    payload={"output_message": result.final_output},
                )
                await u2.events.append(done_event)
                await self._restore_session_idle(
                    uow=u2,
                    session_id=task.session_id,
                    tenant_id=tenant_id,
                )
                from agentos.application.subagent_service import SubAgentService

                await SubAgentService.on_child_task_finished_in_tx(
                    u2,
                    tenant_id=tenant_id,
                    child_task_id=task_id,
                    terminal_status=TaskStatus.COMPLETED,
                    output_message=result.final_output,
                )
                await u2.commit()

        except ExecutionLeaseLostError:
            # 执行权已丢失（续租失败或事务内 fencing 校验失败），租约已被接管，
            # 立即停止执行；消息正常确认，恢复由 RecoveryScanner 承担。
            LOGGER.error(
                "租约已被接管，立即停止 Task 执行",
                extra={"task_id": message.task_id, "worker_id": self._worker_id},
            )
        except asyncio.CancelledError:
            LOGGER.info(
                "Task 执行被取消",
                extra={"task_id": message.task_id},
            )
            raise
        except Exception as exc:
            LOGGER.exception(
                "Task 执行异常，标记为 FAILED",
                extra={"task_id": message.task_id},
            )
            # 记录失败状态，不抛出，允许消息确认（避免无限重试）
            await self._mark_failed(
                task_id=task_id,
                tenant_id=tenant_id,
                error=_user_facing_error(exc),
                lease=lease,
            )
        finally:
            cancel_event.set()
            for bg_task in (renew_task, status_watch_task):
                if bg_task is not None:
                    bg_task.cancel()
                    try:
                        await bg_task
                    except (asyncio.CancelledError, Exception):
                        pass
            await self._unregister_active_task(task_id)
            await self._lease_repo.release(
                task_id=task_id,
                worker_id=self._worker_id,
                fencing_token=lease.fencing_token,
            )

    async def _handle_cancel(self, message: TaskMessage) -> None:
        """取消 Task：标记状态为 CANCELLED 并写入取消事件。"""
        task_id = uuid.UUID(message.task_id)
        tenant_id = message.tenant_id

        # 先通知本进程中的活动 Runner，模型/工具返回后不会继续新的持久化。
        await self._signal_cancel(task_id)

        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None:
                return
            session = await u.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                return
            # Session 行锁将取消与 Worker 的终态写入串行化；重新读取实现状态 CAS。
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            if not task.is_cancellable:
                return
            cancelled = task.with_status(TaskStatus.CANCELLED)
            await u.tasks.save(cancelled)
            # 取消传播：Task 取消立即生效（用户意图优先），同时把该 Task 的
            # 活动 Execution 逐个标记取消请求并投递取消消息——远端/长任务由
            # Execution Worker 通知后端后异步收敛，不等 Task 终态。
            pending_executions = await u.executions.list_pending_by_task(tenant_id, task_id)
            cancel_messages: list[tuple[str, str, str]] = []
            for execution in pending_executions:
                if execution.status == _EXC_QUEUED:
                    cancelled_exec = execution.cancel_queued()
                elif execution.status == _EXC_RUNNING:
                    # CANCEL_REQUESTED 已是取消中，重复请求幂等跳过（不重复发消息）。
                    cancelled_exec = execution.request_cancel()
                else:
                    continue
                if await u.executions.save_status_cas(
                    cancelled_exec, expected_status=execution.status
                ):
                    if execution.status == _EXC_QUEUED:
                        # 排队中直接取消：副作用确定未发出，账本同事务收敛。
                        from agentos.application.execution_service import (
                            resolve_operation_if_pending,
                        )

                        await resolve_operation_if_pending(
                            u, execution.operation_id, tenant_id, "任务取消，执行未开始"
                        )
                    cancel_messages.append(
                        (str(execution.id), str(task_id), execution.status.value)
                    )
            event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_CANCELLED,
                task_id=task_id,
            )
            await u.events.append(event)
            await self._restore_session_idle(
                uow=u,
                session_id=task.session_id,
                tenant_id=tenant_id,
            )
            for exec_id, task_ref, prev_status in cancel_messages:
                message_out = (
                    ExecutionMessage.for_cancel(
                        tenant_id=tenant_id,
                        execution_id=exec_id,
                        task_id=task_ref,
                    )
                    if prev_status != _EXC_QUEUED
                    else None
                )
                if message_out is not None:
                    await u.outbox.publish(
                        topic="agentos.executions",
                        payload=message_out.to_bytes(),
                        idempotency_key=message_out.idempotency_key,
                        tenant_id=tenant_id,
                    )
            from agentos.application.subagent_service import SubAgentService

            await SubAgentService.cascade_cancel_children_in_tx(
                u,
                tenant_id=tenant_id,
                parent_task_id=task_id,
            )
            await SubAgentService.on_child_task_finished_in_tx(
                u,
                tenant_id=tenant_id,
                child_task_id=task_id,
                terminal_status=TaskStatus.CANCELLED,
                error_message="任务已取消",
            )
            await u.commit()
            LOGGER.info(
                "Task 已取消，传播取消请求到 %d 条活动 Execution",
                len(cancel_messages),
                extra={"task_id": message.task_id, "tenant_id": tenant_id},
            )

    async def _handle_recover(self, message: TaskMessage) -> None:
        """按 Recovery generation CAS 恢复过期 Task，并重新投递执行消息。"""
        task_id = uuid.UUID(message.task_id)
        tenant_id = message.tenant_id
        raw_generation = message.payload.get("recovery_generation")
        if not isinstance(raw_generation, int) or isinstance(raw_generation, bool):
            LOGGER.warning(
                "恢复消息缺少有效 recovery_generation，跳过旧格式消息",
                extra={"task_id": message.task_id},
            )
            return

        uow = self._uow_factory()
        async with uow as u:
            current = await u.tasks.get(task_id, tenant_id)
            if current is None or current.is_terminal:
                return
            # 与 Task 状态迁移保持固定锁顺序：先 Session，再 Task CAS，再写事件。
            session = await u.sessions.get_for_update(current.session_id, tenant_id)
            if session is None:
                return
            recovered = await u.tasks.recover_claimed(
                task_id,
                tenant_id,
                raw_generation,
            )
            if recovered is None:
                return

            event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=recovered.session_id,
                event_type=EventType.RUN_RECOVERED,
                task_id=task_id,
                payload={
                    "reason": message.payload.get("reason", ""),
                    "recovery_generation": raw_generation,
                },
            )
            await u.events.append(event)

            retry_msg = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(task_id),
                session_id=str(recovered.session_id),
                generation=raw_generation,
            )
            await u.outbox.publish(
                topic="agentos.tasks",
                payload=retry_msg.to_bytes(),
                idempotency_key=retry_msg.idempotency_key,
                tenant_id=tenant_id,
            )
            await u.commit()

        LOGGER.info(
            "Task 已按 recovery generation 重置为 PENDING",
            extra={"task_id": message.task_id, "generation": raw_generation},
        )

    async def _renew_loop(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        fencing_token: int,
        cancel_event: asyncio.Event,
    ) -> None:
        """后台定时续租，并在续租失败时通知主循环停止。

        职责与取消检测分离：
        - 续租是本循环的唯一硬职责，按固定间隔触发；失败（含过期即失去
          执行权）立即置位 cancel_event 并退出。
        - 跨 Worker 取消经取消消息（同进程 registry）与低频状态兜底传播，
          不在这里每秒轮询。状态兜底由 _status_watch_loop 单独承担。
        """
        while not cancel_event.is_set():
            try:
                await asyncio.wait_for(
                    cancel_event.wait(),
                    timeout=_RENEW_INTERVAL_SECONDS,
                )
                break
            except TimeoutError:
                pass

            if cancel_event.is_set():
                break
            try:
                await self._lease_repo.renew(
                    task_id=task_id,
                    worker_id=self._worker_id,
                    fencing_token=fencing_token,
                    ttl_seconds=_LEASE_TTL_SECONDS,
                )
            except ExecutionLeaseLostError:
                LOGGER.error(
                    "租约续租失败，通知主循环停止",
                    extra={"task_id": str(task_id)},
                )
                cancel_event.set()
                raise
            except Exception:
                LOGGER.warning(
                    "续租异常，下次重试",
                    extra={"task_id": str(task_id)},
                    exc_info=True,
                )

    async def _status_watch_loop(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        cancel_event: asyncio.Event,
    ) -> None:
        """低频轮询 Task 状态，作为跨进程取消消息丢失的兜底。

        跨 Worker 取消的正路是 CANCEL_TASK 消息 → registry 置位本地事件；
        消息丢失（如 Worker 离线期间消息被 ack）时，这里按低频兜底发现
        终态并停止本进程执行。等待审批（WAITING）是正常挂起态，不算取消。
        """
        while not cancel_event.is_set():
            try:
                await asyncio.wait_for(
                    cancel_event.wait(),
                    timeout=_STATUS_POLL_INTERVAL_SECONDS,
                )
                break
            except TimeoutError:
                pass

            if cancel_event.is_set():
                break
            try:
                uow = self._uow_factory()
                async with uow as u:
                    task = await u.tasks.get(task_id, tenant_id)
                if task is None or task.status in {
                    TaskStatus.PAUSED,
                    TaskStatus.COMPLETED,
                    TaskStatus.FAILED,
                    TaskStatus.CANCELLED,
                }:
                    cancel_event.set()
                    break
            except Exception:
                LOGGER.warning(
                    "轮询 Task 取消状态失败，下次继续检查",
                    extra={"task_id": str(task_id)},
                    exc_info=True,
                )

    async def _mark_waiting_for_approval(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        lease: Lease,
    ) -> None:
        """将执行中的 Task/Session 迁移到 WAITING（等待人工审批）。

        与 _mark_cancelled 同款 fenced 写法：lease fencing 校验失败说明
        本 Worker 已失去执行权，交出状态写入。WAITING 之后 finally 释放
        lease，任务由审批决策/过期 sweeper 驱动恢复，不经 RecoveryScanner。
        """
        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            session = await u.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                LOGGER.warning(
                    "Task 转等待审批时找不到 Session，跳过 Session 状态更新",
                    extra={"task_id": str(task_id), "tenant_id": tenant_id},
                )
            if not await u.lock_task_lease(
                task_id=task_id,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            waiting = task.with_status(TaskStatus.WAITING)
            if not await u.tasks.save_fenced(
                waiting,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
                expected_status=TaskStatus.RUNNING,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            if session is not None and session.status == SessionStatus.RUNNING:
                await u.sessions.save(session.with_status(SessionStatus.WAITING))
            waiting_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_PAUSED,
                task_id=task_id,
                payload={"reason": "waiting_approval"},
            )
            await u.events.append(waiting_event)
            await u.commit()
        LOGGER.info(
            "Task 已转入等待人工审批",
            extra={"task_id": str(task_id), "tenant_id": tenant_id},
        )

    async def _mark_waiting_for_execution(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        lease: Lease,
    ) -> None:
        """将执行中的 Task/Session 迁移到 WAITING_EXECUTION（等待长工具执行完成）。

        与 _mark_waiting_for_approval 同款 fenced 写法：lease fencing 校验失败
        说明本 Worker 已失去执行权，交出状态写入。WAITING_EXECUTION 之后
        finally 释放 lease，任务由 Execution 完成通知驱动恢复（Completion
        Handler bump generation 重投），不经 RecoveryScanner。
        """
        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            session = await u.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                LOGGER.warning(
                    "Task 转等待执行时找不到 Session，跳过 Session 状态更新",
                    extra={"task_id": str(task_id), "tenant_id": tenant_id},
                )
            if not await u.lock_task_lease(
                task_id=task_id,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            waiting = task.with_status(TaskStatus.WAITING_EXECUTION)
            if not await u.tasks.save_fenced(
                waiting,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
                expected_status=TaskStatus.RUNNING,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            if session is not None and session.status == SessionStatus.RUNNING:
                await u.sessions.save(session.with_status(SessionStatus.WAITING))
            waiting_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_PAUSED,
                task_id=task_id,
                payload={"reason": "waiting_execution"},
            )
            await u.events.append(waiting_event)
            await u.commit()
        # 竞态兜底：Execution 可能在本任务标记 WAITING_EXECUTION 之前就已
        # 完成（完成通知先到、见 Task 仍 RUNNING 被幂等跳过）。标记提交后
        # 立即复查批次，全部终态则直接恢复重投，不依赖通知再次到来。
        await self._resume_if_no_pending_execution(task_id=task_id, tenant_id=tenant_id)
        LOGGER.info(
            "Task 已转入等待 Execution 完成",
            extra={"task_id": str(task_id), "tenant_id": tenant_id},
        )

    async def _resume_if_no_pending_execution(self, *, task_id: uuid.UUID, tenant_id: str) -> None:
        """挂起后复查：没有等待中的 Execution 与 Sub-Agent 就代次 +1 重投 EXECUTE。"""
        uow = self._uow_factory()
        async with uow as u:
            pending_execs = await u.executions.list_pending_by_task(tenant_id, task_id)
            if pending_execs:
                return
            subagents = getattr(u, "subagents", None)
            if subagents is not None:
                pending_subs = await subagents.list_awaiting_by_parent_task(tenant_id, task_id)
                if pending_subs:
                    return
            claim = await u.tasks.bump_generation_for_resume(task_id, tenant_id)
            if claim is None:
                return
            message = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(task_id),
                session_id=str(claim.session_id),
                generation=claim.generation,
            )
            await u.outbox.publish(
                topic="agentos.tasks",
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=tenant_id,
            )
            await u.commit()
        LOGGER.info(
            "任务挂起时执行批次已全部完成，立即恢复重投",
            extra={"task_id": str(task_id), "generation": claim.generation},
        )

    async def _mark_cancelled(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        lease: Lease | None = None,
    ) -> None:
        """将仍在执行的 Task 安全迁移到 CANCELLED。"""
        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None:
                return
            session = await u.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                return
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            if lease is not None:
                if not await u.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
            cancelled = task.with_status(TaskStatus.CANCELLED)
            if lease is None:
                await u.tasks.save(cancelled)
            elif not await u.tasks.save_fenced(
                cancelled,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
                expected_status=task.status,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            cancelled_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_CANCELLED,
                task_id=task_id,
            )
            await u.events.append(cancelled_event)
            await self._restore_session_idle(
                uow=u,
                session_id=task.session_id,
                tenant_id=tenant_id,
            )
            if lease is not None:
                if not await u.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
            from agentos.application.subagent_service import SubAgentService

            await SubAgentService.cascade_cancel_children_in_tx(
                u,
                tenant_id=tenant_id,
                parent_task_id=task_id,
            )
            await SubAgentService.on_child_task_finished_in_tx(
                u,
                tenant_id=tenant_id,
                child_task_id=task_id,
                terminal_status=TaskStatus.CANCELLED,
                error_message="任务已取消",
            )
            await u.commit()

    async def _mark_failed(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        error: str,
        lease: Lease | None = None,
    ) -> None:
        """标记 Task 为 FAILED 并写入失败事件。"""
        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None:
                return
            session = await u.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                return
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            if lease is not None:
                if not await u.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
            failed = task.with_status(TaskStatus.FAILED, error_message=error)
            if lease is None:
                await u.tasks.save(failed)
            elif not await u.tasks.save_fenced(
                failed,
                worker_id=lease.worker_id,
                fencing_token=lease.fencing_token,
                expected_status=task.status,
            ):
                raise LeaseExpiredError("Task lease fencing 校验失败")
            failed_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_FAILED,
                task_id=task_id,
                payload={"error": error},
            )
            await u.events.append(failed_event)
            await self._restore_session_idle(
                uow=u,
                session_id=task.session_id,
                tenant_id=tenant_id,
            )
            if lease is not None:
                if not await u.lock_task_lease(
                    task_id=task_id,
                    worker_id=lease.worker_id,
                    fencing_token=lease.fencing_token,
                ):
                    raise LeaseExpiredError("Task lease fencing 校验失败")
            from agentos.application.subagent_service import SubAgentService

            await SubAgentService.cascade_cancel_children_in_tx(
                u,
                tenant_id=tenant_id,
                parent_task_id=task_id,
            )
            await SubAgentService.on_child_task_finished_in_tx(
                u,
                tenant_id=tenant_id,
                child_task_id=task_id,
                terminal_status=TaskStatus.FAILED,
                error_message=error,
            )
            await u.commit()

    async def _restore_session_idle(
        self,
        *,
        uow: UnitOfWork,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> None:
        """在 Task 进入终态后释放 Session；保留 WAITING/PAUSED 等人工状态。

        Task 与 Session 在同一个 UnitOfWork 中更新，避免 Task 已完成但 Session
        仍停留在 RUNNING，导致同一会话后续提交持续返回 409。
        """
        session = await uow.sessions.get(session_id, tenant_id)
        if session is None:
            LOGGER.warning(
                "Task 收尾时找不到 Session，跳过状态恢复",
                extra={"session_id": str(session_id), "tenant_id": tenant_id},
            )
            return
        if session.status not in (SessionStatus.RUNNING, SessionStatus.WAITING):
            # WAITING→IDLE：等待审批的任务被取消后，会话同样要释放，
            # 否则永久卡在 WAITING，同会话后续提交全部 409。
            return
        await uow.sessions.save(session.with_status(SessionStatus.IDLE))


def _decode_inline_attachments(payload: dict[str, Any]) -> list[InlineAttachment]:
    """从任务消息 payload 解码内联附件；缺字段或 base64 损坏的条目直接跳过。

    附件字节只用于本次执行；解码失败不应让整个 Task 失败，模型会因附件清单
    缺少对应 ID 而无法读取该附件，错误原因会由工具返回给模型。
    """
    raw_items = payload.get("attachments")
    if not isinstance(raw_items, list):
        return []

    decoded: list[InlineAttachment] = []
    for index, item in enumerate(raw_items):
        if not isinstance(item, dict):
            continue
        attachment_id = str(item.get("attachment_id", "")).strip()
        content_b64 = item.get("content_b64")
        if not attachment_id or not isinstance(content_b64, str):
            LOGGER.warning(
                "内联附件缺少 attachment_id 或 content_b64，已跳过",
                extra={"attachment_index": index},
            )
            continue
        try:
            content = base64.b64decode(content_b64, validate=True)
        except (binascii.Error, ValueError):
            LOGGER.warning(
                "内联附件 base64 解码失败，已跳过",
                extra={"attachment_id": attachment_id},
            )
            continue
        decoded.append(
            InlineAttachment(
                attachment_id=attachment_id,
                display_name=str(item.get("display_name") or "attachment"),
                extension=str(item.get("extension") or "").lstrip(".").lower(),
                content=content,
            )
        )
    return decoded
