"""Worker Handler：从 Queue 消息恢复并执行 Task。

规则：
- Handler 只负责消息路由和状态编排，不复制任何领域规则。
- 所有业务逻辑通过应用服务（ApplicationService / AgentLoop）调用。
- 每个消息处理开始前校验 Lease fencing_token，失败立即停止执行。
- 续租通过后台 asyncio.Task 定期触发，续租失败时设置取消标志。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.session import SessionStatus
from agentos.domain.task import TaskStatus
from agentos.runtime.task_loop_runner import LoopResult, TaskLoopRunner
from agentos.worker.lease import LeaseConflictError, LeaseExpiredError, LeaseRepository
from agentos.worker.message import TaskAction, TaskMessage

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 续租间隔：租约 TTL 的一半，留出足够余量
_RENEW_INTERVAL_SECONDS = 25
_LEASE_TTL_SECONDS = 60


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

    loop_runner_factory 返回 TaskLoopRunner 实例（来自 runtime/task_loop_runner.py），
    由 Worker runner.py 在启动时注入真实实现，不使用 stub。
    """

    def __init__(
        self,
        worker_id: str,
        lease_repo: LeaseRepository,
        uow_factory: Callable[[], UnitOfWork],
        loop_runner_factory: Callable[[], TaskLoopRunner],
    ) -> None:
        self._worker_id = worker_id
        self._lease_repo = lease_repo
        self._uow_factory = uow_factory
        self._loop_runner_factory = loop_runner_factory

    async def handle(self, message: TaskMessage) -> None:
        """处理一条消息；路由到对应的动作处理器。"""
        action = message.action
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

        # 2. 启动后台续租任务
        cancel_event = asyncio.Event()
        renew_task = asyncio.create_task(
            self._renew_loop(
                task_id=task_id,
                fencing_token=lease.fencing_token,
                cancel_event=cancel_event,
            )
        )

        task = None
        try:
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

                running_task = task.with_status(TaskStatus.RUNNING)
                await u.tasks.save(running_task)

                event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=task.session_id,
                    event_type=EventType.TASK_STARTED,
                    task_id=task_id,
                )
                await u.events.append(event)
                await u.commit()

            # 4. 运行 AgentLoop（使用真实 TaskLoopRunner，由工厂注入）
            loop_runner: TaskLoopRunner = self._loop_runner_factory()
            result: LoopResult = await loop_runner.run_task(
                task_id=task_id,
                tenant_id=tenant_id,
                session_id=task.session_id,
                input_message=task.input_message,
                cancel_event=cancel_event,
            )

            # Agent Loop can return a structured dependency failure without raising.
            # Preserve that outcome instead of exposing it as a successful empty task.
            if result.finish_reason != "stop" or result.error_message:
                await self._mark_failed(
                    task_id=task_id,
                    tenant_id=tenant_id,
                    error=result.error_message or f"Agent Loop 结束原因：{result.finish_reason}",
                )
                return

            # 5. 记录完成状态
            uow2 = self._uow_factory()
            async with uow2 as u2:
                finished = running_task.with_status(
                    TaskStatus.COMPLETED,
                    output_message=result.final_output,
                )
                await u2.tasks.save(finished)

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
                await u2.commit()

        except LeaseExpiredError:
            # 续租失败，租约已被接管，立即停止执行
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
        except Exception:
            LOGGER.exception(
                "Task 执行异常，标记为 FAILED",
                extra={"task_id": message.task_id},
            )
            # 记录失败状态，不抛出，允许消息确认（避免无限重试）
            await self._mark_failed(
                task_id=task_id,
                tenant_id=tenant_id,
                error="执行异常，详见日志",
            )
        finally:
            cancel_event.set()
            renew_task.cancel()
            try:
                await renew_task
            except (asyncio.CancelledError, Exception):
                pass
            await self._lease_repo.release(
                task_id=task_id,
                worker_id=self._worker_id,
                fencing_token=lease.fencing_token,
            )

    async def _handle_cancel(self, message: TaskMessage) -> None:
        """取消 Task：标记状态为 CANCELLED 并写入取消事件。"""
        task_id = uuid.UUID(message.task_id)
        tenant_id = message.tenant_id

        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            if not task.is_cancellable:
                return
            cancelled = task.with_status(TaskStatus.CANCELLED)
            await u.tasks.save(cancelled)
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
            await u.commit()

    async def _handle_recover(self, message: TaskMessage) -> None:
        """恢复 Task：将 RUNNING/WAITING 状态重置为 PENDING，触发重新执行。

        重置后 Outbox 会写入新的 EXECUTE_TASK 消息，由 OutboxRelay 投递。
        """
        task_id = uuid.UUID(message.task_id)
        tenant_id = message.tenant_id

        uow = self._uow_factory()
        async with uow as u:
            task = await u.tasks.get(task_id, tenant_id)
            if task is None or task.is_terminal:
                return
            # 重置为 PENDING，清空 lease_id，等待重新调度
            recovered = task.with_status(TaskStatus.PENDING, lease_id="")
            await u.tasks.save(recovered)

            event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.RUN_RECOVERED,
                task_id=task_id,
                payload={"reason": message.payload.get("reason", "")},
            )
            await u.events.append(event)

            # 重新投递执行消息
            retry_msg = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(task_id),
                session_id=str(task.session_id),
            )
            await u.outbox.publish(
                topic="agentos.tasks",
                payload=retry_msg.to_bytes(),
                idempotency_key=retry_msg.idempotency_key,
                tenant_id=tenant_id,
            )
            await u.commit()

        LOGGER.info(
            "Task 已重置为 PENDING，等待重新调度",
            extra={"task_id": message.task_id},
        )

    async def _renew_loop(
        self,
        task_id: uuid.UUID,
        fencing_token: int,
        cancel_event: asyncio.Event,
    ) -> None:
        """后台续租循环；续租失败时设置 cancel_event 通知主循环立即停止。"""
        while not cancel_event.is_set():
            await asyncio.sleep(_RENEW_INTERVAL_SECONDS)
            if cancel_event.is_set():
                break
            try:
                await self._lease_repo.renew(
                    task_id=task_id,
                    worker_id=self._worker_id,
                    fencing_token=fencing_token,
                    ttl_seconds=_LEASE_TTL_SECONDS,
                )
            except LeaseExpiredError:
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

    async def _mark_failed(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        error: str,
    ) -> None:
        """标记 Task 为 FAILED 并写入失败事件。"""
        try:
            uow = self._uow_factory()
            async with uow as u:
                task = await u.tasks.get(task_id, tenant_id)
                if task is None or task.is_terminal:
                    return
                failed = task.with_status(TaskStatus.FAILED, error_message=error)
                await u.tasks.save(failed)
                event = AgentEvent.create(
                    tenant_id=tenant_id,
                    session_id=task.session_id,
                    event_type=EventType.TASK_FAILED,
                    task_id=task_id,
                    payload={"error": error},
                )
                await u.events.append(event)
                await self._restore_session_idle(
                    uow=u,
                    session_id=task.session_id,
                    tenant_id=tenant_id,
                )
                await u.commit()
        except Exception:
            LOGGER.exception(
                "标记 FAILED 时发生异常",
                extra={"task_id": str(task_id)},
            )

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
        if session.status != SessionStatus.RUNNING:
            return
        await uow.sessions.save(session.with_status(SessionStatus.IDLE))
