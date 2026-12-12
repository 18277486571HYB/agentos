"""SubAgentService：分布式 Sub-Agent 编排、挂起唤醒、级联取消与调用树查询服务。

核心职责：
- 支撑一期 One-Shot 并行委派（agent.delegate）与二期 Continuable 异步子会话
  （agent.spawn / agent.wait / agent.send_message / agent.cancel）。
- 硬护栏：强制执行 max_spawn_depth、max_subagents_per_task、工具/Skill 权限单调递减
  及模型分层路由（inherit / fast / strong）。
- 事务完整性：子 Session/Task/委托建单/Outbox 投递与父子状态联动均在同一 UoW 事务内提交；
  fork 模式克隆前严格清洗未闭合的 pending_tool_calls，保证子会话事件流配对合法。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from agentos.application.ports.event_index_message import EventIndexMessage
from agentos.application.skill_availability import resolve_session_skills
from agentos.domain.errors import (
    ConflictError,
    ForbiddenError,
    InvalidArgumentError,
    NotFoundError,
    PolicyViolationError,
)
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.hooks import parse_session_hooks
from agentos.domain.loop import LoopConfig
from agentos.domain.session import Session, SessionStatus
from agentos.domain.subagent import (
    SubAgentContextMode,
    SubAgentDelegation,
    SubAgentMode,
    SubAgentModelTier,
    SubAgentStatus,
    SubAgentWaitMode,
)
from agentos.domain.task import Task, TaskStatus
from agentos.worker.message import TaskMessage

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

UowFactory = Callable[[], "UnitOfWork"]

_RESULT_SUMMARY_MAX_CHARS = 12_000
_FORK_COPY_EVENT_TYPES: frozenset[EventType] = frozenset(
    {
        EventType.CONTEXT_COMPACTED,
        EventType.USER_MESSAGE,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_RESULT,
        EventType.TOOL_ERROR,
    }
)


def _clip_summary(text: str | None) -> str | None:
    if text is None:
        return None
    clean = text.strip()
    if len(clean) <= _RESULT_SUMMARY_MAX_CHARS:
        return clean
    return clean[:_RESULT_SUMMARY_MAX_CHARS] + "\n...[结果过长已截断]"


def _build_fork_events_for_child(
    source_events: list[AgentEvent],
    *,
    tenant_id: str,
    child_session_id: uuid.UUID,
) -> list[AgentEvent]:
    """从父会话活跃事件中清洗并克隆合法配对的对话历史到子会话。

    必须剔除失败/取消任务的残缺步骤以及尾部尚未落账的 ``pending_tool_calls``，
    避免子会话启动即被 ``validate_history`` 拒绝。
    """
    ordered = sorted(source_events, key=lambda event: event.sequence or 0)
    failed_tasks = {
        event.task_id
        for event in ordered
        if event.task_id is not None
        and event.event_type in {EventType.TASK_FAILED, EventType.TASK_CANCELLED}
    }

    # 筛选出可供子会话克隆的历史事件
    filtered: list[AgentEvent] = []
    for event in ordered:
        if event.event_type not in _FORK_COPY_EVENT_TYPES:
            continue
        if event.task_id is not None and event.task_id in failed_tasks:
            continue
        if event.payload.get("context_policy") == "ephemeral":
            continue
        filtered.append(event)

    # 剔除末尾或中间任何缺少 tool_result 的未闭合 MODEL_RESPONSE(tool_calls)
    completed_call_ids: set[str] = set()
    for event in filtered:
        if event.event_type in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}:
            cid = event.correlation_id or event.payload.get("tool_call_id")
            if isinstance(cid, str) and cid:
                completed_call_ids.add(cid)

    valid_model_events: set[uuid.UUID] = set()
    for event in filtered:
        if event.event_type != EventType.MODEL_RESPONSE:
            continue
        raw_calls = event.payload.get("tool_calls") or []
        if not isinstance(raw_calls, list) or not raw_calls:
            valid_model_events.add(event.id)
            continue
        call_ids = [
            str(item.get("id", ""))
            for item in raw_calls
            if isinstance(item, dict) and item.get("id")
        ]
        if call_ids and all(cid in completed_call_ids for cid in call_ids):
            valid_model_events.add(event.id)

    valid_call_ids: set[str] = set()
    for event in filtered:
        if event.event_type == EventType.MODEL_RESPONSE and event.id in valid_model_events:
            for item in event.payload.get("tool_calls") or []:
                if isinstance(item, dict) and item.get("id"):
                    valid_call_ids.add(str(item["id"]))

    cloned: list[AgentEvent] = []
    for event in filtered:
        if event.event_type == EventType.MODEL_RESPONSE and event.id not in valid_model_events:
            continue
        if event.event_type in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}:
            cid = event.correlation_id or event.payload.get("tool_call_id")
            if not isinstance(cid, str) or cid not in valid_call_ids:
                continue
        payload = dict(event.payload)
        if event.event_type == EventType.CONTEXT_COMPACTED:
            payload.pop("compressed_to_sequence", None)
            payload.pop("compressed_from_sequence", None)
        cloned.append(
            AgentEvent.create(
                tenant_id=tenant_id,
                session_id=child_session_id,
                event_type=event.event_type,
                task_id=None,
                step_index=event.step_index,
                correlation_id=event.correlation_id,
                payload=payload,
            )
        )
    return cloned


def _build_child_instructions(*, role: str, expected_output: str, base_instructions: str) -> str:
    sections: list[str] = [f"你的委派角色：{role.strip() or '专业子代理'}。"]
    if expected_output.strip():
        sections.append(f"期望输出格式与要求：\n{expected_output.strip()}")
    if base_instructions.strip():
        sections.append(f"附加约束：\n{base_instructions.strip()}")
    sections.append("请专注完成当前子任务并返回高信噪比、基于已确认事实的精炼结论。")
    return "\n\n".join(sections)


def _intersect_preserving_order(
    parent_items: Collection[str] | None,
    requested_items: list[str] | None,
) -> list[str]:
    parent_list = [str(item) for item in (parent_items or ()) if str(item).strip()]
    if not requested_items:
        return list(dict.fromkeys(parent_list))
    parent_set = set(parent_list)
    return [
        str(item)
        for item in dict.fromkeys(requested_items)
        if str(item).strip() and str(item) in parent_set
    ]


class SubAgentService:
    """分布式 Sub-Agent 委派、挂起唤醒、级联取消与调用树服务。"""

    def __init__(self, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def delegate_or_spawn(
        self,
        *,
        tenant_id: str,
        user_id: str,
        parent_session_id: uuid.UUID,
        parent_task_id: uuid.UUID,
        parent_tool_call_id: str,
        parent_model_config: dict[str, Any],
        parent_runtime_policy: dict[str, Any],
        parent_loop_config: LoopConfig,
        parent_tool_names: Collection[str] | None,
        parent_skill_names: Collection[str] | None,
        parent_spawn_depth: int,
        root_task_id: uuid.UUID | None,
        root_session_id: uuid.UUID | None,
        mode: SubAgentMode | str,
        role: str,
        prompt: str,
        expected_output: str = "",
        base_instructions: str = "",
        context_mode: SubAgentContextMode | str = SubAgentContextMode.FRESH,
        model_tier: SubAgentModelTier | str = SubAgentModelTier.INHERIT,
        requested_tool_names: list[str] | None = None,
        requested_skill_names: list[str] | None = None,
        max_steps: int | None = None,
        parent_hooks: Mapping[str, Any] | None = None,
    ) -> SubAgentDelegation:
        """创建并入队一个子 Agent；同一 ``parent_tool_call_id`` 恢复重放时幂等返回。"""
        resolved_mode = mode if isinstance(mode, SubAgentMode) else SubAgentMode(str(mode))
        resolved_ctx = (
            context_mode
            if isinstance(context_mode, SubAgentContextMode)
            else SubAgentContextMode(str(context_mode))
        )
        resolved_tier = (
            model_tier
            if isinstance(model_tier, SubAgentModelTier)
            else SubAgentModelTier(str(model_tier))
        )

        async with self._uow_factory() as uow:
            existing = await uow.subagents.get_by_parent_tool_call(
                tenant_id, parent_task_id, parent_tool_call_id
            )
            if existing is not None:
                return existing

            next_depth = parent_spawn_depth + 1
            if parent_loop_config.max_spawn_depth <= 0:
                raise ForbiddenError("当前会话配置已禁用 Sub-Agent 派生能力（max_spawn_depth=0）")
            if next_depth > parent_loop_config.max_spawn_depth:
                raise ForbiddenError(
                    f"Sub-Agent 递归深度超出上限（当前深度 {next_depth} > "
                    f"最大允许 {parent_loop_config.max_spawn_depth}）"
                )

            spawned_count = await uow.subagents.count_by_parent_task(tenant_id, parent_task_id)
            if spawned_count >= parent_loop_config.max_subagents_per_task:
                raise PolicyViolationError(
                    f"单任务最多派生 {parent_loop_config.max_subagents_per_task} 个子 Agent，"
                    "已达上限"
                )

            child_tools = _intersect_preserving_order(parent_tool_names, requested_tool_names)
            child_skills = _intersect_preserving_order(parent_skill_names, requested_skill_names)
            anchored_skills = await resolve_session_skills(
                uow,
                tenant_id=tenant_id,
                skill_names=child_skills,
            )

            child_model_config = dict(parent_model_config)
            if resolved_tier is SubAgentModelTier.FAST and parent_loop_config.subagent_fast_model:
                child_model_config["model"] = parent_loop_config.subagent_fast_model
            elif (
                resolved_tier is SubAgentModelTier.STRONG
                and parent_loop_config.subagent_strong_model
            ):
                child_model_config["model"] = parent_loop_config.subagent_strong_model
            resolved_model_name = str(child_model_config.get("model", ""))

            child_policy = dict(parent_runtime_policy or {})
            capped_steps = parent_loop_config.max_steps
            if max_steps is not None and not isinstance(max_steps, bool) and max_steps > 0:
                capped_steps = min(int(max_steps), parent_loop_config.max_steps)
            child_policy["max_steps"] = capped_steps

            effective_root_task = root_task_id or parent_task_id
            effective_root_session = root_session_id or parent_session_id
            clean_role = role.strip() or "子代理"

            subagent_meta = {
                "is_subagent": True,
                "mode": resolved_mode.value,
                "context_mode": resolved_ctx.value,
                "role": clean_role,
                "root_task_id": str(effective_root_task),
                "root_session_id": str(effective_root_session),
                "parent_task_id": str(parent_task_id),
                "parent_session_id": str(parent_session_id),
                "spawn_depth": next_depth,
            }

            inherited_hooks = parse_session_hooks(parent_hooks).for_subagent()
            child_config: dict[str, Any] = {
                "instructions": _build_child_instructions(
                    role=clean_role,
                    expected_output=expected_output,
                    base_instructions=base_instructions,
                ),
                "model_config": child_model_config,
                "tool_names": child_tools,
                "skill_names": child_skills,
                "skills": anchored_skills,
                "runtime_policy": child_policy,
            }
            if not inherited_hooks.is_empty:
                child_config["hooks"] = inherited_hooks.to_dict()

            child_session = Session.create(
                tenant_id=tenant_id,
                config=child_config,
                user_id=user_id,
                title=f"[Sub-Agent] {clean_role}",
                metadata={"subagent": subagent_meta},
            ).with_status(SessionStatus.RUNNING)
            await uow.sessions.save(child_session)

            # 若选择 fork 上下文模式：同事务克隆父会话清洗后的合法历史到子会话作为起点
            if resolved_ctx is SubAgentContextMode.FORK:
                load_active = getattr(uow.events, "load_active_session_events", None)
                if callable(load_active):
                    parent_events = list(await load_active(parent_session_id, tenant_id))
                else:
                    parent_events = list(
                        await uow.events.load_session_events(parent_session_id, tenant_id)
                    )
                for cloned_event in _build_fork_events_for_child(
                    parent_events,
                    tenant_id=tenant_id,
                    child_session_id=child_session.id,
                ):
                    await uow.events.append(cloned_event)

            child_task = Task.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                input_message=prompt.strip(),
                metadata={"subagent": subagent_meta},
            )
            await uow.tasks.save(child_task)

            created_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                event_type=EventType.TASK_CREATED,
                task_id=child_task.id,
                payload={"input_message": prompt.strip(), "attachments": []},
            )
            await uow.events.append(created_event)

            user_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                event_type=EventType.USER_MESSAGE,
                task_id=child_task.id,
                payload={"content": prompt.strip()},
            )
            persisted_user = await uow.events.append(user_event)
            if persisted_user is not None:
                index_msg = EventIndexMessage.from_event(persisted_user)
                await uow.outbox.publish(
                    topic="agentos.events.index",
                    payload=index_msg.to_bytes(),
                    idempotency_key=index_msg.idempotency_key,
                    tenant_id=tenant_id,
                )

            awaiting_parent = resolved_mode is SubAgentMode.DELEGATE
            delegation = SubAgentDelegation.create(
                tenant_id=tenant_id,
                root_task_id=effective_root_task,
                root_session_id=effective_root_session,
                parent_task_id=parent_task_id,
                parent_session_id=parent_session_id,
                parent_tool_call_id=parent_tool_call_id,
                child_session_id=child_session.id,
                child_task_id=child_task.id,
                mode=resolved_mode,
                context_mode=resolved_ctx,
                role=clean_role,
                prompt=prompt.strip(),
                model_tier=resolved_tier,
                resolved_model=resolved_model_name,
                spawn_depth=next_depth,
                awaiting_parent=awaiting_parent,
                wait_mode=SubAgentWaitMode.ALL,
                wait_group_id=parent_tool_call_id if awaiting_parent else None,
            )
            persisted_delegation = await uow.subagents.save(delegation)

            exec_message = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(child_task.id),
                session_id=str(child_session.id),
            )
            await uow.outbox.publish(
                topic="agentos.tasks",
                payload=exec_message.to_bytes(),
                idempotency_key=exec_message.idempotency_key,
                tenant_id=tenant_id,
            )
            await uow.commit()

        LOGGER.info(
            "已派生 Sub-Agent 任务",
            extra={
                "tenant_id": tenant_id,
                "parent_task_id": str(parent_task_id),
                "child_task_id": str(persisted_delegation.child_task_id),
                "child_session_id": str(persisted_delegation.child_session_id),
                "mode": resolved_mode.value,
                "context_mode": resolved_ctx.value,
                "spawn_depth": next_depth,
            },
        )
        return persisted_delegation

    async def wait_for_subagents(
        self,
        *,
        tenant_id: str,
        parent_session_id: uuid.UUID,
        parent_task_id: uuid.UUID,
        parent_tool_call_id: str,
        sub_session_ids: list[uuid.UUID] | None = None,
        wait_for: SubAgentWaitMode | str = SubAgentWaitMode.ALL,
    ) -> tuple[list[SubAgentDelegation], bool]:
        """检查目标子 Agent 是否已就绪；未就绪时标为 awaiting_parent 并通知 Loop 挂起。"""
        mode = (
            wait_for if isinstance(wait_for, SubAgentWaitMode) else SubAgentWaitMode(str(wait_for))
        )
        async with self._uow_factory() as uow:
            if sub_session_ids:
                targets: list[SubAgentDelegation] = []
                for sid in dict.fromkeys(sub_session_ids):
                    item = await uow.subagents.get_by_child_session(
                        tenant_id, parent_session_id, sid
                    )
                    if item is None:
                        raise NotFoundError("SubAgentSession", str(sid))
                    targets.append(item)
            else:
                targets = await uow.subagents.list_by_parent_session(tenant_id, parent_session_id)

            if not targets:
                return [], True

            running_ids = [item.id for item in targets if not item.status.is_terminal]
            if not running_ids:
                return targets, True

            if mode is SubAgentWaitMode.ANY and any(item.status.is_terminal for item in targets):
                return targets, True

            await uow.subagents.mark_awaiting(
                tenant_id,
                running_ids,
                parent_task_id=parent_task_id,
                wait_mode=mode,
                wait_group_id=parent_tool_call_id,
                updated_at=datetime.now(UTC),
            )
            await uow.commit()
            return targets, False

    async def send_message_to_subagent(
        self,
        *,
        tenant_id: str,
        parent_session_id: uuid.UUID,
        parent_task_id: uuid.UUID,
        parent_tool_call_id: str,
        sub_session_id: uuid.UUID,
        message: str,
        wait: bool = True,
    ) -> tuple[SubAgentDelegation, bool]:
        """向已有 Continuable 子 Agent 发送追问或返工指令；恢复重放时幂等返回。"""
        clean_msg = message.strip()
        if not clean_msg:
            raise InvalidArgumentError("发送给子 Agent 的指令 message 不能为空", field="message")

        async with self._uow_factory() as uow:
            # 幂等重放保护：如果本轮 tool_call_id 已经创建过新一轮 child_task，直接查当前状态
            existing_turn = await uow.subagents.get_by_parent_tool_call(
                tenant_id, parent_task_id, parent_tool_call_id
            )
            if existing_turn is not None:
                return existing_turn, (
                    not existing_turn.awaiting_parent or existing_turn.status.is_terminal
                )

            delegation = await uow.subagents.get_by_child_session(
                tenant_id, parent_session_id, sub_session_id
            )
            if delegation is None:
                raise NotFoundError("SubAgentSession", str(sub_session_id))
            if delegation.status in {SubAgentStatus.CANCELLED, SubAgentStatus.CLOSED}:
                raise ConflictError(
                    f"子 Agent {sub_session_id} 当前处于 {delegation.status.value} 状态，"
                    "无法继续追问"
                )
            if delegation.status == SubAgentStatus.RUNNING:
                raise ConflictError(
                    f"子 Agent {sub_session_id} 正在执行中，请先调用 agent.wait 等待其当前轮次完成"
                )

            child_session = await uow.sessions.get_for_update(sub_session_id, tenant_id)
            if child_session is None:
                raise NotFoundError("Session", str(sub_session_id))
            if not child_session.can_accept_task:
                raise ConflictError(
                    f"子会话 {sub_session_id} 状态为 {child_session.status.value}，"
                    "暂时无法接收新任务"
                )

            subagent_meta = dict(child_session.metadata.get("subagent") or {})
            subagent_meta["parent_task_id"] = str(parent_task_id)

            new_child_task = Task.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                input_message=clean_msg,
                metadata={"subagent": subagent_meta},
            )
            await uow.tasks.save(new_child_task)
            await uow.sessions.save(child_session.with_status(SessionStatus.RUNNING))

            created_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                event_type=EventType.TASK_CREATED,
                task_id=new_child_task.id,
                payload={"input_message": clean_msg, "attachments": []},
            )
            await uow.events.append(created_event)

            user_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=child_session.id,
                event_type=EventType.USER_MESSAGE,
                task_id=new_child_task.id,
                payload={"content": clean_msg},
            )
            persisted_user = await uow.events.append(user_event)
            if persisted_user is not None:
                index_msg = EventIndexMessage.from_event(persisted_user)
                await uow.outbox.publish(
                    topic="agentos.events.index",
                    payload=index_msg.to_bytes(),
                    idempotency_key=index_msg.idempotency_key,
                    tenant_id=tenant_id,
                )

            updated = await uow.subagents.update_for_new_turn(
                tenant_id,
                delegation.id,
                parent_task_id=parent_task_id,
                child_task_id=new_child_task.id,
                prompt=clean_msg,
                awaiting_parent=wait,
                wait_mode=SubAgentWaitMode.ALL,
                wait_group_id=parent_tool_call_id if wait else None,
                updated_at=datetime.now(UTC),
                parent_tool_call_id=parent_tool_call_id,
            )
            exec_message = TaskMessage.for_execute(
                tenant_id=tenant_id,
                task_id=str(new_child_task.id),
                session_id=str(child_session.id),
            )
            await uow.outbox.publish(
                topic="agentos.tasks",
                payload=exec_message.to_bytes(),
                idempotency_key=exec_message.idempotency_key,
                tenant_id=tenant_id,
            )
            await uow.commit()

        assert updated is not None
        return updated, (not wait)

    async def cancel_subagent(
        self,
        *,
        tenant_id: str,
        parent_session_id: uuid.UUID,
        sub_session_id: uuid.UUID,
    ) -> SubAgentDelegation:
        """显式取消某个子 Agent 及其底层在途任务。"""
        async with self._uow_factory() as uow:
            delegation = await uow.subagents.get_by_child_session(
                tenant_id, parent_session_id, sub_session_id
            )
            if delegation is None:
                raise NotFoundError("SubAgentSession", str(sub_session_id))

            now = datetime.now(UTC)
            child_task = await uow.tasks.get(delegation.child_task_id, tenant_id)
            if child_task is not None and not child_task.is_terminal and child_task.is_cancellable:
                child_session = await uow.sessions.get_for_update(sub_session_id, tenant_id)
                child_task = await uow.tasks.get(delegation.child_task_id, tenant_id)
                if (
                    child_task is not None
                    and not child_task.is_terminal
                    and child_task.is_cancellable
                ):
                    await uow.tasks.save(child_task.with_status(TaskStatus.CANCELLED))
                    await uow.events.append(
                        AgentEvent.create(
                            tenant_id=tenant_id,
                            session_id=sub_session_id,
                            event_type=EventType.TASK_CANCELLED,
                            task_id=child_task.id,
                        )
                    )
                    if child_session is not None and child_session.status in {
                        SessionStatus.RUNNING,
                        SessionStatus.WAITING,
                    }:
                        await uow.sessions.save(child_session.with_status(SessionStatus.IDLE))
                    cancel_msg = TaskMessage.for_cancel(
                        tenant_id=tenant_id,
                        task_id=str(child_task.id),
                    )
                    await uow.outbox.publish(
                        topic="agentos.tasks",
                        payload=cancel_msg.to_bytes(),
                        idempotency_key=cancel_msg.idempotency_key,
                        tenant_id=tenant_id,
                    )
                    await self.cascade_cancel_children_in_tx(
                        uow,
                        tenant_id=tenant_id,
                        parent_task_id=child_task.id,
                    )

            updated = await uow.subagents.update_terminal_by_child_task(
                tenant_id,
                delegation.child_task_id,
                status=SubAgentStatus.CANCELLED,
                result_summary="子 Agent 已被父会话主动取消",
                finished_at=now,
            )
            await uow.commit()
        return updated or delegation

    @classmethod
    async def on_child_task_finished_in_tx(
        cls,
        uow: UnitOfWork,
        *,
        tenant_id: str,
        child_task_id: uuid.UUID,
        terminal_status: TaskStatus,
        output_message: str | None = None,
        error_message: str | None = None,
    ) -> uuid.UUID | None:
        """在子 Task 终态写事务内同步更新委托状态并原子唤醒等待中的父 Task。

        返回被唤醒的父 Task ID（未唤醒时返回 None）。
        """
        subagents = getattr(uow, "subagents", None)
        if subagents is None:
            return None
        existing = await subagents.get_by_child_task(tenant_id, child_task_id)
        if existing is None:
            return None

        if terminal_status == TaskStatus.COMPLETED:
            target_status = SubAgentStatus.COMPLETED
            summary = _clip_summary(output_message or "")
        elif terminal_status == TaskStatus.CANCELLED:
            target_status = SubAgentStatus.CANCELLED
            summary = _clip_summary(error_message or "子任务已取消")
        else:
            target_status = SubAgentStatus.FAILED
            summary = _clip_summary(error_message or "子任务执行失败")

        now = datetime.now(UTC)
        await subagents.update_terminal_by_child_task(
            tenant_id,
            child_task_id,
            status=target_status,
            result_summary=summary,
            finished_at=now,
        )

        if not existing.awaiting_parent:
            return None

        if existing.wait_mode == SubAgentWaitMode.ANY and existing.wait_group_id:
            await subagents.clear_wait_group(
                tenant_id,
                existing.parent_task_id,
                existing.wait_group_id,
                updated_at=now,
            )

        parent_task = await uow.tasks.get(existing.parent_task_id, tenant_id)
        if parent_task is None or parent_task.status != TaskStatus.WAITING_EXECUTION:
            return None

        executions = getattr(uow, "executions", None)
        if executions is not None:
            pending_execs = await executions.list_pending_by_task(
                tenant_id, existing.parent_task_id
            )
            if pending_execs:
                return None
        pending_subs = await subagents.list_awaiting_by_parent_task(
            tenant_id, existing.parent_task_id
        )
        if pending_subs:
            return None

        claim = await uow.tasks.bump_generation_for_resume(existing.parent_task_id, tenant_id)
        if claim is None:
            return None

        resume_msg = TaskMessage.for_execute(
            tenant_id=tenant_id,
            task_id=str(claim.task_id),
            session_id=str(claim.session_id),
            generation=claim.generation,
        )
        await uow.outbox.publish(
            topic="agentos.tasks",
            payload=resume_msg.to_bytes(),
            idempotency_key=resume_msg.idempotency_key,
            tenant_id=tenant_id,
        )
        LOGGER.info(
            "子 Agent 完成且等待批次全部就绪，已同事务唤醒父任务",
            extra={
                "parent_task_id": str(claim.task_id),
                "child_task_id": str(child_task_id),
                "generation": claim.generation,
            },
        )
        return claim.task_id

    @classmethod
    async def cascade_cancel_children_in_tx(
        cls,
        uow: UnitOfWork,
        *,
        tenant_id: str,
        parent_task_id: uuid.UUID,
    ) -> int:
        """父任务取消时，在同一事务内级联标记并投递全部子任务取消消息。"""
        subagents = getattr(uow, "subagents", None)
        if subagents is None:
            return 0
        running = await subagents.list_running_by_parent_task(tenant_id, parent_task_id)
        if not running:
            return 0
        now = datetime.now(UTC)
        cancelled_count = 0
        for item in running:
            await subagents.update_terminal_by_child_task(
                tenant_id,
                item.child_task_id,
                status=SubAgentStatus.CANCELLED,
                result_summary="父任务已取消，子任务级联取消",
                finished_at=now,
            )
            child_task = await uow.tasks.get(item.child_task_id, tenant_id)
            if child_task is not None and not child_task.is_terminal:
                cancel_msg = TaskMessage.for_cancel(
                    tenant_id=tenant_id,
                    task_id=str(child_task.id),
                )
                await uow.outbox.publish(
                    topic="agentos.tasks",
                    payload=cancel_msg.to_bytes(),
                    idempotency_key=cancel_msg.idempotency_key,
                    tenant_id=tenant_id,
                )
                cancelled_count += 1
        return cancelled_count

    async def get_task_tree(self, *, tenant_id: str, task_id: uuid.UUID) -> dict[str, Any]:
        """查询任意 Task 所在完整调用树及全树 Token / 费用归集。"""
        async with self._uow_factory() as uow:
            probe_task = await uow.tasks.get(task_id, tenant_id)
            if probe_task is None:
                raise NotFoundError("Task", str(task_id))

            delegation = await uow.subagents.get_by_child_task(tenant_id, task_id)
            root_task_id = delegation.root_task_id if delegation is not None else task_id
            root_task = (
                await uow.tasks.get(root_task_id, tenant_id)
                if root_task_id != task_id
                else probe_task
            )
            if root_task is None:
                raise NotFoundError("Task", str(root_task_id))

            root_session = await uow.sessions.get(root_task.session_id, tenant_id)
            delegations = await uow.subagents.list_by_root_task(tenant_id, root_task_id)

            all_session_ids: list[uuid.UUID] = [root_task.session_id]
            for item in delegations:
                if item.child_session_id not in all_session_ids:
                    all_session_ids.append(item.child_session_id)
            usage_map = await uow.subagents.sum_usage_by_sessions(tenant_id, all_session_ids)

        def _usage_dict(session_id: uuid.UUID) -> dict[str, int]:
            totals = usage_map.get(session_id)
            if totals is None:
                return {
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "total_tokens": 0,
                    "cost_micro_usd": 0,
                    "tool_calls": 0,
                }
            return {
                "input_tokens": totals.input_tokens,
                "output_tokens": totals.output_tokens,
                "total_tokens": totals.total_tokens,
                "cost_micro_usd": totals.cost_micro_usd,
                "tool_calls": totals.tool_calls,
            }

        children_by_parent_session: dict[uuid.UUID, list[SubAgentDelegation]] = {}
        for item in delegations:
            children_by_parent_session.setdefault(item.parent_session_id, []).append(item)

        def _build_child_node(item: SubAgentDelegation) -> dict[str, Any]:
            child_nodes = [
                _build_child_node(sub)
                for sub in children_by_parent_session.get(item.child_session_id, [])
            ]
            return {
                "id": str(item.id),
                "task_id": str(item.child_task_id),
                "session_id": str(item.child_session_id),
                "parent_task_id": str(item.parent_task_id),
                "parent_session_id": str(item.parent_session_id),
                "role": item.role,
                "mode": item.mode.value,
                "context_mode": item.context_mode.value,
                "model_tier": item.model_tier.value,
                "model": item.resolved_model,
                "spawn_depth": item.spawn_depth,
                "status": item.status.value,
                "turn_count": item.turn_count,
                "prompt": item.prompt,
                "result_summary": item.result_summary,
                "created_at": item.created_at.isoformat(),
                "finished_at": item.finished_at.isoformat() if item.finished_at else None,
                "usage": _usage_dict(item.child_session_id),
                "children": child_nodes,
            }

        root_model = ""
        if root_session is not None and isinstance(root_session.config, dict):
            mc = root_session.config.get("model_config")
            if isinstance(mc, dict):
                root_model = str(mc.get("model", ""))

        root_children = [
            _build_child_node(sub)
            for sub in children_by_parent_session.get(root_task.session_id, [])
        ]
        root_node = {
            "id": str(root_task.id),
            "task_id": str(root_task.id),
            "session_id": str(root_task.session_id),
            "parent_task_id": None,
            "parent_session_id": None,
            "role": "主 Agent",
            "mode": "root",
            "context_mode": "fresh",
            "model_tier": "inherit",
            "model": root_model,
            "spawn_depth": 0,
            "status": root_task.status.value,
            "turn_count": 1,
            "prompt": root_task.input_message,
            "result_summary": _clip_summary(root_task.output_message or root_task.error_message),
            "created_at": root_task.created_at.isoformat(),
            "finished_at": root_task.finished_at.isoformat() if root_task.finished_at else None,
            "usage": _usage_dict(root_task.session_id),
            "children": root_children,
        }

        total_usage = {
            "input_tokens": sum(u.input_tokens for u in usage_map.values()),
            "output_tokens": sum(u.output_tokens for u in usage_map.values()),
            "total_tokens": sum(u.total_tokens for u in usage_map.values()),
            "cost_micro_usd": sum(u.cost_micro_usd for u in usage_map.values()),
            "tool_calls": sum(u.tool_calls for u in usage_map.values()),
        }
        max_depth = max((item.spawn_depth for item in delegations), default=0)
        return {
            "root_task_id": str(root_task.id),
            "root_session_id": str(root_task.session_id),
            "node_count": 1 + len(delegations),
            "max_depth": max_depth,
            "total_usage": total_usage,
            "root": root_node,
        }
