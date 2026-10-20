"""TaskApplicationService：Task 提交与查询的应用服务。

规则：
- 只依赖 domain 层实体、domain/ports.py 中的 Port 和 stdlib。
- 业务状态变更必须通过 UnitOfWork 提交，保证原子性。
- 路由层统一通过此服务操作，禁止直接访问 Repository。
"""

from __future__ import annotations

import base64
import uuid
from typing import TYPE_CHECKING

from agentos.application.ports.event_index_message import EventIndexMessage
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.session import SessionStatus
from agentos.domain.task import Task, TaskStatus
from agentos.worker.message import TaskMessage

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class TaskApplicationService:
    """聚合 Task 提交与查询用例的应用服务。"""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def submit_task(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        input_message: str,
        attachments: list[InlineAttachment] | None = None,
        principal_scopes: frozenset[str] | None = None,
    ) -> Task:
        """向 Session 提交一条 Task；Session 须处于 IDLE 状态。

        创建 Task 后同步写入 TASK_CREATED 事件和 SESSION_RUNNING 状态变更，
        三者在同一事务内提交，保证一致性。附件字节随执行消息内联传递给 Worker，
        AgentOS 不持久化附件：事件里的附件清单只含文件名与大小，供前端展示。

        ``principal_scopes`` 是提交者令牌的权限集合，随消息传给 Worker，
        用于校验插件工具声明的 required_scopes；None 表示不校验。
        """
        async with self._uow as uow:
            session = await uow.sessions.get_for_update(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            if not session.can_accept_task:
                raise ConflictError(
                    f"Session {session_id} 当前状态为 {session.status}，无法接受新 Task"
                )

            task = Task.create(
                tenant_id=tenant_id,
                session_id=session_id,
                input_message=input_message,
                # 随 Task 持久化提交者权限，恢复重投时仍按同一份权限执行；
                # 键名与 TaskMessage payload 保持一致，见 TaskHandler._handle_recover。
                metadata=(
                    {"principal_scopes": sorted(principal_scopes)}
                    if principal_scopes is not None
                    else None
                ),
            )
            await uow.tasks.save(task)

            inline_attachments = attachments or []
            # 展示用清单：只暴露文件名与大小，不含内容或存储引用。
            display_attachments = [
                {"name": a.display_name, "size": a.size_bytes} for a in inline_attachments
            ]

            # 将 Session 状态迁移为 RUNNING
            running_session = session.with_status(SessionStatus.RUNNING)
            await uow.sessions.save(running_session)

            event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=EventType.TASK_CREATED,
                task_id=task.id,
                payload={"input_message": input_message, "attachments": display_attachments},
            )
            await uow.events.append(event)

            # Persist the conversational turn in the session event stream.  The
            # context engine rebuilds model history from these events; keeping
            # the user message separate from TASK_CREATED also lets later Tasks
            # see the complete user/assistant conversation.
            user_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=EventType.USER_MESSAGE,
                task_id=task.id,
                payload={"content": input_message},
            )
            persisted_user_event = await uow.events.append(user_event)
            if persisted_user_event is not None:
                index_message = EventIndexMessage.from_event(persisted_user_event)
                await uow.outbox.publish(
                    topic="agentos.events.index",
                    payload=index_message.to_bytes(),
                    idempotency_key=index_message.idempotency_key,
                    tenant_id=tenant_id,
                )

            task_message = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(task.id),
                session_id=str(session_id),
                attachments=[
                    {
                        "attachment_id": a.attachment_id,
                        "display_name": a.display_name,
                        "extension": a.extension,
                        "content_b64": base64.b64encode(a.content).decode("ascii"),
                    }
                    for a in inline_attachments
                ]
                or None,
                principal_scopes=(
                    sorted(principal_scopes) if principal_scopes is not None else None
                ),
            )
            await uow.outbox.publish(
                topic="agentos.tasks",
                payload=task_message.to_bytes(),
                idempotency_key=task_message.idempotency_key,
                tenant_id=tenant_id,
            )

            await uow.commit()
        return task

    async def get_task(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
    ) -> Task:
        """查询 Task；不存在或不属于当前租户时抛出 NotFoundError。"""
        async with self._uow as uow:
            task = await uow.tasks.get(task_id, tenant_id)
        if task is None:
            raise NotFoundError("Task", str(task_id))
        return task

    async def list_tasks_by_session(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Task]:
        """分页列出 Session 下的 Task，按 created_at 降序。"""
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            return await uow.tasks.list_by_session(
                session_id, tenant_id, limit=limit, offset=offset
            )

    async def cancel_task(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
    ) -> Task:
        """取消 Task；仅可取消 PENDING / RUNNING / WAITING / PAUSED 状态的 Task。"""
        async with self._uow as uow:
            task = await uow.tasks.get(task_id, tenant_id)
            if task is None:
                raise NotFoundError("Task", str(task_id))
            session = await uow.sessions.get_for_update(task.session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(task.session_id))
            # Refresh the task after taking the Session lock so cancellation and
            # submission observe a consistent per-session ordering.
            task = await uow.tasks.get(task_id, tenant_id)
            if task is None:
                raise NotFoundError("Task", str(task_id))
            if not task.is_cancellable:
                raise ConflictError(f"Task {task_id} 当前状态为 {task.status}，不允许取消")
            cancelled = task.with_status(TaskStatus.CANCELLED)
            await uow.tasks.save(cancelled)

            event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=task.session_id,
                event_type=EventType.TASK_CANCELLED,
                task_id=task.id,
            )
            await uow.events.append(event)
            if session.status == SessionStatus.RUNNING:
                await uow.sessions.save(session.with_status(SessionStatus.IDLE))

            cancel_message = TaskMessage.for_cancel(
                tenant_id=tenant_id,
                task_id=str(task.id),
            )
            await uow.outbox.publish(
                topic="agentos.tasks",
                payload=cancel_message.to_bytes(),
                idempotency_key=cancel_message.idempotency_key,
                tenant_id=tenant_id,
            )
            await uow.commit()
        return cancelled

    async def load_session_events(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        """加载 Session 的事件流，SSE 补发和历史查询使用。

        不校验 Session 归属——事件存储已按 tenant_id 隔离，此方法仅透传查询。
        """
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            return await uow.events.load_session_events(
                session_id, tenant_id, after_sequence=after_sequence
            )
