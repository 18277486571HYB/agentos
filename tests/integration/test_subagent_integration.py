"""分布式 Sub-Agent 真实 PostgreSQL 端到端集成测试（覆盖一期与二期全部链路）。"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest

from agentos.application.subagent_service import SubAgentService
from agentos.domain.errors import ForbiddenError, PolicyViolationError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import (
    LoopConfig,
    ModelMessage,
    ModelResponse,
    ToolCall,
    ToolResult,
    UsageMetrics,
)
from agentos.domain.session import Session, SessionStatus
from agentos.domain.subagent import (
    SubAgentContextMode,
    SubAgentMode,
    SubAgentStatus,
    SubAgentWaitMode,
)
from agentos.domain.task import Task, TaskStatus
from agentos.domain.usage import UsageCategory, UsageRecord
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop, PersistentLoopRequest
from agentos.runtime.subagent_tools import SUBAGENT_TOOL_NAMES
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import LeaseRepository
from agentos.worker.message import TaskAction, TaskMessage
from agentos.worker.waiting_execution_sweeper import WaitingExecutionSweeper

_TENANT = "tenant-subagent-int"


class _DummyToolExecutor:
    """集成测试占位普通工具执行器；Sub-Agent 元工具由 Loop 内置处理。"""

    async def execute(self, call: ToolCall, **_: object) -> ToolResult:
        return ToolResult(tool_call_id=call.id, output="dummy-ok")


class _ScriptedModelGateway:
    """按 session_id（或模型配置）返回预设推理序列的 Fake ModelGateway。"""

    def __init__(
        self,
        responder: Callable[[dict[str, Any], list[ModelMessage], list[Any]], ModelResponse],
    ) -> None:
        self._responder = responder
        self.seen_tool_names_by_model: list[tuple[str, list[str]]] = []

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 60.0,
    ) -> ModelResponse:
        del loop_config, timeout_seconds
        model_name = str(model_config.get("model", ""))
        self.seen_tool_names_by_model.append((model_name, [t.name for t in tools]))
        return self._responder(model_config, messages, tools)

    async def stream_complete_response(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 120.0,
        on_delta: Any = None,
    ) -> ModelResponse:
        del on_delta
        return await self.complete(
            messages=messages,
            tools=tools,
            model_config=model_config,
            loop_config=loop_config,
            timeout_seconds=timeout_seconds,
        )


async def _drain_task_outbox(pool: asyncpg.Pool, tenant_id: str) -> list[TaskMessage]:
    """从 outbox 表中领取待投递的 agentos.tasks 消息并标记 delivered。"""
    owner = f"test-relay-{uuid.uuid4().hex[:8]}"
    token = uuid.uuid4()
    now = datetime.now(UTC)
    claimed: list[TaskMessage] = []
    with tenant_scope(tenant_id):
        async with PostgresUnitOfWork(pool) as uow:
            msgs = await uow.outbox.claim_pending(
                limit=50,
                lease_owner=owner,
                lease_token=token,
                now=now,
                lease_expires_at=now + timedelta(seconds=30),
            )
            for msg in msgs:
                if msg.topic == "agentos.tasks":
                    claimed.append(TaskMessage.from_bytes(msg.payload))
                await uow.outbox.mark_delivered(
                    message_id=msg.id,
                    lease_owner=owner,
                    lease_token=token,
                    delivered_at=datetime.now(UTC),
                )
            await uow.commit()
    return claimed


@pytest.mark.asyncio
async def test_phase1_parallel_delegate_end_to_end_via_task_handler(
    postgres_pool: asyncpg.Pool,
) -> None:
    """一期闭环：真实 TaskHandler + PersistentAgentLoop 并行 delegate、挂起、子完成后唤醒恢复。"""
    parent_session = Session.create(
        tenant_id=_TENANT,
        config={
            "instructions": "你是主控调度助手",
            "model_config": {"provider": "newapi", "model": "main-model"},
            "tool_names": [],
            "skill_names": [],
            "runtime_policy": {
                "max_spawn_depth": 2,
                "max_subagents_per_task": 8,
                "subagent_fast_model": "fast-model-v1",
                "subagent_strong_model": "strong-model-v1",
            },
        },
        user_id="user-1",
    ).with_status(SessionStatus.RUNNING)
    parent_task = Task.create(
        tenant_id=_TENANT,
        session_id=parent_session.id,
        input_message="帮我同时调研 A 和 B 两个方案",
    )

    with tenant_scope(_TENANT):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            await uow.sessions.save(parent_session)
            await uow.tasks.save(parent_task)
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=parent_session.id,
                    event_type=EventType.USER_MESSAGE,
                    task_id=parent_task.id,
                    payload={"content": parent_task.input_message},
                )
            )
            await uow.commit()

    def _scripted_reply(
        model_config: dict[str, Any], messages: list[ModelMessage], tools: list[Any]
    ) -> ModelResponse:
        del tools
        model = str(model_config.get("model", ""))
        if model == "fast-model-v1":
            return ModelResponse(
                content="方案 A 调研结论：成本低",
                finish_reason="stop",
                usage=UsageMetrics(provider="newapi", input_tokens=20, output_tokens=10),
            )
        if model == "strong-model-v1":
            return ModelResponse(
                content="方案 B 调研结论：性能强",
                finish_reason="stop",
                usage=UsageMetrics(provider="newapi", input_tokens=30, output_tokens=15),
            )
        # 主 Agent：若已有 2 条 tool 结果则返回最终汇总；否则并行发出 2 个 agent.delegate
        tool_msgs = [m for m in messages if m.role.value == "tool"]
        if len(tool_msgs) >= 2:
            outputs = [json.loads(m.content)["result"] for m in tool_msgs]
            return ModelResponse(
                content=f"综合汇总：{' | '.join(outputs)}",
                finish_reason="stop",
                usage=UsageMetrics(provider="newapi", input_tokens=40, output_tokens=20),
            )
        return ModelResponse(
            content="",
            finish_reason="tool_calls",
            tool_calls=(
                ToolCall(
                    id="call-del-a",
                    tool_name="agent.delegate",
                    args={"role": "方案A专员", "prompt": "分析方案 A", "model_tier": "fast"},
                    arguments_json=json.dumps(
                        {"role": "方案A专员", "prompt": "分析方案 A", "model_tier": "fast"},
                        ensure_ascii=False,
                    ),
                ),
                ToolCall(
                    id="call-del-b",
                    tool_name="agent.delegate",
                    args={"role": "方案B专员", "prompt": "分析方案 B", "model_tier": "strong"},
                    arguments_json=json.dumps(
                        {"role": "方案B专员", "prompt": "分析方案 B", "model_tier": "strong"},
                        ensure_ascii=False,
                    ),
                ),
            ),
            usage=UsageMetrics(provider="newapi", input_tokens=25, output_tokens=12),
        )

    gateway = _ScriptedModelGateway(_scripted_reply)
    lease_repo = LeaseRepository(postgres_pool)

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    def _loop_factory() -> PersistentAgentLoop:
        return PersistentAgentLoop(
            uow_factory=_uow_factory,
            model_gateway=gateway,  # type: ignore[arg-type]
            tool_executor=_DummyToolExecutor(),  # type: ignore[arg-type]
            worker_id="worker-int",
        )

    handler = TaskHandler(
        worker_id="worker-int",
        lease_repo=lease_repo,
        uow_factory=_uow_factory,
        loop_runner_factory=_loop_factory,
    )

    # 1. 执行父任务首轮：并行发出 2 个 delegate，父任务应挂起在 WAITING_EXECUTION
    await handler.handle(
        TaskMessage.for_execute(
            tenant_id=_TENANT,
            task_id=str(parent_task.id),
            session_id=str(parent_session.id),
        )
    )

    with tenant_scope(_TENANT):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            p_task_after = await uow.tasks.get(parent_task.id, _TENANT)
            p_sess_after = await uow.sessions.get(parent_session.id, _TENANT)
            delegations = await uow.subagents.list_by_root_task(_TENANT, parent_task.id)
    assert p_task_after is not None and p_task_after.status == TaskStatus.WAITING_EXECUTION
    assert p_sess_after is not None and p_sess_after.status == SessionStatus.WAITING
    assert len(delegations) == 2
    assert {d.resolved_model for d in delegations} == {"fast-model-v1", "strong-model-v1"}
    assert all(d.awaiting_parent is True and d.spawn_depth == 1 for d in delegations)

    child_msgs = await _drain_task_outbox(postgres_pool, _TENANT)
    execute_msgs = [m for m in child_msgs if m.action == TaskAction.EXECUTE_TASK]
    assert len(execute_msgs) == 2

    # 2. 执行第 1 个子任务：完成后父任务仍等待第 2 个，绝不提前唤醒
    await handler.handle(execute_msgs[0])
    mid_msgs = await _drain_task_outbox(postgres_pool, _TENANT)
    assert [m for m in mid_msgs if m.task_id == str(parent_task.id)] == []

    # 3. 执行第 2 个子任务：全部完成，应同事务生成父任务恢复消息（generation=2）
    await handler.handle(execute_msgs[1])
    resume_msgs = await _drain_task_outbox(postgres_pool, _TENANT)
    parent_resumes = [m for m in resume_msgs if m.task_id == str(parent_task.id)]
    assert len(parent_resumes) == 1
    assert parent_resumes[0].payload.get("execution_generation") == 1

    # 4. 重投执行父任务恢复消息：第 1 步幂等拿回两个子结果，第 2 步完成汇总
    await handler.handle(parent_resumes[0])
    with tenant_scope(_TENANT):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            p_final = await uow.tasks.get(parent_task.id, _TENANT)
            p_sess_final = await uow.sessions.get(parent_session.id, _TENANT)
            all_dels = await uow.subagents.list_by_root_task(_TENANT, parent_task.id)
    assert p_final is not None and p_final.status == TaskStatus.COMPLETED
    assert "方案 A 调研结论：成本低" in (p_final.output_message or "")
    assert "方案 B 调研结论：性能强" in (p_final.output_message or "")
    assert p_sess_final is not None and p_sess_final.status == SessionStatus.IDLE
    assert len(all_dels) == 2  # 幂等恢复未重复创建子任务


@pytest.mark.asyncio
async def test_phase2_spawn_fork_wait_any_send_message_and_cancel(
    postgres_pool: asyncpg.Pool,
) -> None:
    """二期闭环：spawn(fork/fresh) + wait(any) + send_message 多轮追问与重放幂等 + cancel。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    svc = SubAgentService(_uow_factory)
    parent_sess = Session.create(
        tenant_id=_TENANT,
        config={"model_config": {"provider": "newapi", "model": "main-m"}, "tool_names": ["t.a"]},
        user_id="user-p2",
    ).with_status(SessionStatus.RUNNING)
    parent_task = Task.create(
        tenant_id=_TENANT,
        session_id=parent_sess.id,
        input_message="拆两个后台专员并支持追问",
    ).with_status(TaskStatus.RUNNING)

    with tenant_scope(_TENANT):
        async with _uow_factory() as uow:
            await uow.sessions.save(parent_sess)
            await uow.tasks.save(parent_task)
            # 写入一条已闭合历史 + 一条未闭合 pending tool_calls
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=parent_sess.id,
                    event_type=EventType.USER_MESSAGE,
                    task_id=parent_task.id,
                    payload={"content": "历史背景：客户要求 24h 内交付"},
                )
            )
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=parent_sess.id,
                    event_type=EventType.MODEL_RESPONSE,
                    task_id=parent_task.id,
                    payload={"content": "收到，了解 24h 时限"},
                )
            )
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=parent_sess.id,
                    event_type=EventType.MODEL_RESPONSE,
                    task_id=parent_task.id,
                    payload={
                        "content": "",
                        "tool_calls": [{"id": "call-sp-1", "name": "agent.spawn"}],
                    },
                )
            )
            await uow.commit()

        # 1. spawn S1(fork) 与 S2(fresh)
        d1 = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-p2",
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-sp-1",
            parent_model_config={"provider": "newapi", "model": "main-m"},
            parent_runtime_policy={},
            parent_loop_config=LoopConfig(),
            parent_tool_names=["t.a"],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=parent_task.id,
            root_session_id=parent_sess.id,
            mode=SubAgentMode.SPAWN,
            role="专员一",
            prompt="起草第一版方案",
            context_mode=SubAgentContextMode.FORK,
        )
        d2 = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-p2",
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-sp-2",
            parent_model_config={"provider": "newapi", "model": "main-m"},
            parent_runtime_policy={},
            parent_loop_config=LoopConfig(),
            parent_tool_names=["t.a"],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=parent_task.id,
            root_session_id=parent_sess.id,
            mode=SubAgentMode.SPAWN,
            role="专员二",
            prompt="准备备选方案",
            context_mode=SubAgentContextMode.FRESH,
        )
        assert not d1.awaiting_parent and not d2.awaiting_parent

        # 验证 S1 克隆了 2 条已闭合历史 + 1 条新 prompt，共 3 条核心消息（不含未闭合 call-sp-1）
        async with _uow_factory() as uow:
            s1_events = await uow.events.load_active_session_events(d1.child_session_id, _TENANT)
        assert not any(
            e.event_type == EventType.MODEL_RESPONSE and e.payload.get("tool_calls")
            for e in s1_events
        )
        assert any(
            e.event_type == EventType.USER_MESSAGE and "24h" in str(e.payload.get("content", ""))
            for e in s1_events
        )

        # 2. agent.wait(wait_for=any) 标记两个专员并把父任务置入 WAITING_EXECUTION
        items, all_done = await svc.wait_for_subagents(
            tenant_id=_TENANT,
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-wait-1",
            sub_session_ids=[d1.child_session_id, d2.child_session_id],
            wait_for=SubAgentWaitMode.ANY,
        )
        assert len(items) == 2 and all_done is False

        async with _uow_factory() as uow:
            cur_p = await uow.tasks.get(parent_task.id, _TENANT)
            assert cur_p is not None
            await uow.tasks.save(cur_p.with_status(TaskStatus.WAITING_EXECUTION))
            await uow.commit()

        # 3. 专员一先完成：wait(any) 应清理整组 awaiting_parent 并立刻唤醒父任务；专员二仍 RUNNING
        async with _uow_factory() as uow:
            c1 = await uow.tasks.get(d1.child_task_id, _TENANT)
            s1 = await uow.sessions.get_for_update(d1.child_session_id, _TENANT)
            assert c1 is not None and s1 is not None
            await uow.tasks.save(
                c1.with_status(TaskStatus.COMPLETED, output_message="第一版方案已出")
            )
            await uow.sessions.save(s1.with_status(SessionStatus.IDLE))
            woken_id = await SubAgentService.on_child_task_finished_in_tx(
                uow,
                tenant_id=_TENANT,
                child_task_id=d1.child_task_id,
                terminal_status=TaskStatus.COMPLETED,
                output_message="第一版方案已出",
            )
            await uow.commit()
        assert woken_id == parent_task.id

        async with _uow_factory() as uow:
            d2_after_wait = await uow.subagents.get_by_child_session(
                _TENANT, parent_sess.id, d2.child_session_id
            )
            p_after_wait = await uow.tasks.get(parent_task.id, _TENANT)
            assert p_after_wait is not None
            await uow.tasks.save(p_after_wait.with_status(TaskStatus.RUNNING))
            await uow.commit()
        assert d2_after_wait is not None
        assert d2_after_wait.status == SubAgentStatus.RUNNING
        assert d2_after_wait.awaiting_parent is False

        # 4. send_message(wait=True) 对专员一发起第 2 轮追问
        turn2_del, ready2 = await svc.send_message_to_subagent(
            tenant_id=_TENANT,
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-msg-1",
            sub_session_id=d1.child_session_id,
            message="请补齐成本估算",
            wait=True,
        )
        assert ready2 is False
        assert turn2_del.turn_count == 2
        assert turn2_del.parent_tool_call_id == "call-msg-1"
        assert turn2_del.child_task_id != d1.child_task_id

        # 父任务进入 WAITING_EXECUTION，随后第 2 轮子任务完成唤醒父任务
        async with _uow_factory() as uow:
            p_msg_wait = await uow.tasks.get(parent_task.id, _TENANT)
            assert p_msg_wait is not None
            await uow.tasks.save(p_msg_wait.with_status(TaskStatus.WAITING_EXECUTION))
            await uow.commit()

        async with _uow_factory() as uow:
            c1_t2 = await uow.tasks.get(turn2_del.child_task_id, _TENANT)
            s1_t2 = await uow.sessions.get_for_update(d1.child_session_id, _TENANT)
            assert c1_t2 is not None and s1_t2 is not None
            await uow.tasks.save(
                c1_t2.with_status(TaskStatus.COMPLETED, output_message="成本约 1200 元")
            )
            await uow.sessions.save(s1_t2.with_status(SessionStatus.IDLE))
            woken_t2 = await SubAgentService.on_child_task_finished_in_tx(
                uow,
                tenant_id=_TENANT,
                child_task_id=turn2_del.child_task_id,
                terminal_status=TaskStatus.COMPLETED,
                output_message="成本约 1200 元",
            )
            await uow.commit()
        assert woken_t2 == parent_task.id

        # 关键回归测试：用同一 parent_tool_call_id 重放 send_message，必须幂等返回而不开启第 3 轮！
        replayed_del, replayed_ready = await svc.send_message_to_subagent(
            tenant_id=_TENANT,
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-msg-1",
            sub_session_id=d1.child_session_id,
            message="请补齐成本估算",
            wait=True,
        )
        assert replayed_ready is True
        assert replayed_del.turn_count == 2
        assert replayed_del.result_summary == "成本约 1200 元"

        # 5. cancel 运行中的专员二
        cancelled_d2 = await svc.cancel_subagent(
            tenant_id=_TENANT,
            parent_session_id=parent_sess.id,
            sub_session_id=d2.child_session_id,
        )
        assert cancelled_d2.status == SubAgentStatus.CANCELLED


@pytest.mark.asyncio
async def test_guardrails_depth_cutoff_cascade_cancel_and_sweeper(
    postgres_pool: asyncpg.Pool,
) -> None:
    """校验深度物理剔除工具、单任务派生上限、级联取消与 Sweeper 兜底。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    svc = SubAgentService(_uow_factory)

    # 1. 深度到达 max_spawn_depth=1：PersistentAgentLoop 不再注入 agent.*，且服务层直接拒绝
    child_sess = Session.create(
        tenant_id=_TENANT,
        config={
            "model_config": {"provider": "newapi", "model": "child-m"},
            "tool_names": [],
            "runtime_policy": {"max_spawn_depth": 1, "max_subagents_per_task": 2},
        },
        user_id="user-g",
        metadata={"subagent": {"spawn_depth": 1, "root_task_id": str(uuid.uuid4())}},
    ).with_status(SessionStatus.RUNNING)
    child_task = Task.create(
        tenant_id=_TENANT,
        session_id=child_sess.id,
        input_message="子任务自我执行",
    ).with_status(TaskStatus.RUNNING)

    with tenant_scope(_TENANT):
        async with _uow_factory() as uow:
            await uow.sessions.save(child_sess)
            await uow.tasks.save(child_task)
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=child_sess.id,
                    event_type=EventType.USER_MESSAGE,
                    task_id=child_task.id,
                    payload={"content": "子任务自我执行"},
                )
            )
            await uow.commit()

        gateway = _ScriptedModelGateway(
            lambda *_: ModelResponse(content="子任务直接完成", finish_reason="stop")
        )
        loop = PersistentAgentLoop(
            uow_factory=_uow_factory,
            model_gateway=gateway,  # type: ignore[arg-type]
            tool_executor=_DummyToolExecutor(),  # type: ignore[arg-type]
            worker_id="w-depth",
        )
        res = await loop.run(
            PersistentLoopRequest(
                task_id=child_task.id,
                tenant_id=_TENANT,
                session_id=child_sess.id,
                input_message="子任务自我执行",
                cancel_event=asyncio.Event(),
            )
        )
        assert res.finish_reason == "stop"
        assert gateway.seen_tool_names_by_model
        seen_names = gateway.seen_tool_names_by_model[0][1]
        assert not any(name in SUBAGENT_TOOL_NAMES for name in seen_names)

        with pytest.raises(ForbiddenError, match="递归深度"):
            await svc.delegate_or_spawn(
                tenant_id=_TENANT,
                user_id="user-g",
                parent_session_id=child_sess.id,
                parent_task_id=child_task.id,
                parent_tool_call_id="call-too-deep",
                parent_model_config={"model": "child-m"},
                parent_runtime_policy={"max_spawn_depth": 1},
                parent_loop_config=LoopConfig(max_spawn_depth=1),
                parent_tool_names=[],
                parent_skill_names=[],
                parent_spawn_depth=1,
                root_task_id=child_task.id,
                root_session_id=child_sess.id,
                mode=SubAgentMode.DELEGATE,
                role="孙子代理",
                prompt="越界派生",
            )

        # 2. 单任务上限 max_subagents_per_task=2 + 级联取消 + Sweeper 兜底
        parent_sess = Session.create(
            tenant_id=_TENANT,
            config={
                "model_config": {"model": "p-m"},
                "runtime_policy": {"max_subagents_per_task": 2},
            },
            user_id="user-g",
        ).with_status(SessionStatus.RUNNING)
        parent_task = Task.create(
            tenant_id=_TENANT, session_id=parent_sess.id, input_message="父任务"
        ).with_status(TaskStatus.WAITING_EXECUTION)
        async with _uow_factory() as uow:
            await uow.sessions.save(parent_sess)
            await uow.tasks.save(parent_task)
            await uow.commit()

        d1 = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-g",
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="c-1",
            parent_model_config={"model": "p-m"},
            parent_runtime_policy={"max_subagents_per_task": 2},
            parent_loop_config=LoopConfig(max_subagents_per_task=2),
            parent_tool_names=[],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=parent_task.id,
            root_session_id=parent_sess.id,
            mode=SubAgentMode.DELEGATE,
            role="子1",
            prompt="p1",
        )
        await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-g",
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="c-2",
            parent_model_config={"model": "p-m"},
            parent_runtime_policy={"max_subagents_per_task": 2},
            parent_loop_config=LoopConfig(max_subagents_per_task=2),
            parent_tool_names=[],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=parent_task.id,
            root_session_id=parent_sess.id,
            mode=SubAgentMode.DELEGATE,
            role="子2",
            prompt="p2",
        )
        with pytest.raises(PolicyViolationError, match="最多派生 2 个子 Agent"):
            await svc.delegate_or_spawn(
                tenant_id=_TENANT,
                user_id="user-g",
                parent_session_id=parent_sess.id,
                parent_task_id=parent_task.id,
                parent_tool_call_id="c-3",
                parent_model_config={"model": "p-m"},
                parent_runtime_policy={"max_subagents_per_task": 2},
                parent_loop_config=LoopConfig(max_subagents_per_task=2),
                parent_tool_names=[],
                parent_skill_names=[],
                parent_spawn_depth=0,
                root_task_id=parent_task.id,
                root_session_id=parent_sess.id,
                mode=SubAgentMode.DELEGATE,
                role="子3",
                prompt="p3",
            )

        # Sweeper 检查：还有 awaiting_parent=True 的子任务时不唤醒
        sweeper = WaitingExecutionSweeper(uow_factory=_uow_factory, pool=postgres_pool)
        async with _uow_factory() as uow:
            p_claim = type(
                "Claim",
                (),
                {"tenant_id": _TENANT, "task_id": parent_task.id, "session_id": parent_sess.id},
            )()
        await sweeper._inspect_one(_uow_factory, p_claim)
        async with _uow_factory() as uow:
            p_still_wait = await uow.tasks.get(parent_task.id, _TENANT)
            assert p_still_wait is not None and p_still_wait.status == TaskStatus.WAITING_EXECUTION

        # 级联取消全部子任务后，等待中子集清空，Sweeper 再扫即唤醒父任务
        async with _uow_factory() as uow:
            cnt = await SubAgentService.cascade_cancel_children_in_tx(
                uow, tenant_id=_TENANT, parent_task_id=parent_task.id
            )
            await uow.commit()
        assert cnt == 2

        await _drain_task_outbox(postgres_pool, _TENANT)
        await sweeper._inspect_one(_uow_factory, p_claim)
        sweeper_resumes = await _drain_task_outbox(postgres_pool, _TENANT)
        assert any(
            m.task_id == str(parent_task.id) and m.action == TaskAction.EXECUTE_TASK
            for m in sweeper_resumes
        )
        assert d1.id is not None


@pytest.mark.asyncio
async def test_task_tree_usage_aggregation_and_rls_isolation(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 Root -> Child -> GrandChild 三层调用树、全树成本归集及 RLS 多租户隔离。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    svc = SubAgentService(_uow_factory)
    root_sess = Session.create(
        tenant_id=_TENANT,
        config={"model_config": {"model": "root-model"}},
        user_id="user-tree",
    ).with_status(SessionStatus.RUNNING)
    root_task = Task.create(
        tenant_id=_TENANT, session_id=root_sess.id, input_message="分析全局架构"
    ).with_status(TaskStatus.RUNNING)

    with tenant_scope(_TENANT):
        async with _uow_factory() as uow:
            await uow.sessions.save(root_sess)
            await uow.tasks.save(root_task)
            await uow.commit()

        child_del = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-tree",
            parent_session_id=root_sess.id,
            parent_task_id=root_task.id,
            parent_tool_call_id="call-c",
            parent_model_config={"model": "root-model"},
            parent_runtime_policy={"max_spawn_depth": 3},
            parent_loop_config=LoopConfig(max_spawn_depth=3),
            parent_tool_names=[],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=root_task.id,
            root_session_id=root_sess.id,
            mode=SubAgentMode.DELEGATE,
            role="架构研究员",
            prompt="拆解后端模块",
        )
        grandchild_del = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-tree",
            parent_session_id=child_del.child_session_id,
            parent_task_id=child_del.child_task_id,
            parent_tool_call_id="call-gc",
            parent_model_config={"model": "child-model"},
            parent_runtime_policy={"max_spawn_depth": 3},
            parent_loop_config=LoopConfig(max_spawn_depth=3),
            parent_tool_names=[],
            parent_skill_names=[],
            parent_spawn_depth=1,
            root_task_id=root_task.id,
            root_session_id=root_sess.id,
            mode=SubAgentMode.DELEGATE,
            role="SQL 审计员",
            prompt="核对索引",
        )

        # 向三层会话分别写入真实 UsageRecord
        usage_rows = [
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=root_sess.id,
                task_id=root_task.id,
                category=UsageCategory.LLM_INPUT_TOKENS,
                quantity=100,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=root_sess.id,
                task_id=root_task.id,
                category=UsageCategory.LLM_OUTPUT_TOKENS,
                quantity=50,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=root_sess.id,
                task_id=root_task.id,
                category=UsageCategory.LLM_COST,
                quantity=1,
                unit_cost_micro_usd=1000,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=child_del.child_session_id,
                task_id=child_del.child_task_id,
                category=UsageCategory.LLM_INPUT_TOKENS,
                quantity=200,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=child_del.child_session_id,
                task_id=child_del.child_task_id,
                category=UsageCategory.TOOL_CALL,
                quantity=3,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=grandchild_del.child_session_id,
                task_id=grandchild_del.child_task_id,
                category=UsageCategory.LLM_OUTPUT_TOKENS,
                quantity=80,
            ),
            UsageRecord.create(
                tenant_id=_TENANT,
                agent_id="main",
                session_id=grandchild_del.child_session_id,
                task_id=grandchild_del.child_task_id,
                category=UsageCategory.LLM_COST,
                quantity=1,
                unit_cost_micro_usd=2500,
            ),
        ]
        async with _uow_factory() as uow:
            for rec in usage_rows:
                await uow.usage.save(rec)
            await uow.commit()

        # 通过孙子任务反查，也能自动追溯到 root_task_id 并返回完整三层树与全树成本
        tree = await svc.get_task_tree(tenant_id=_TENANT, task_id=grandchild_del.child_task_id)
        assert tree["root_task_id"] == str(root_task.id)
        assert tree["node_count"] == 3
        assert tree["max_depth"] == 2
        assert tree["total_usage"] == {
            "input_tokens": 300,
            "output_tokens": 130,
            "total_tokens": 430,
            "cost_micro_usd": 3500,
            "tool_calls": 3,
        }
        assert len(tree["root"]["children"]) == 1
        assert len(tree["root"]["children"][0]["children"]) == 1
        assert tree["root"]["children"][0]["children"][0]["role"] == "SQL 审计员"

    # 跨租户隔离开关：在另一租户上下文内完全不可见
    with tenant_scope("tenant-other"):
        async with _uow_factory() as uow:
            isolated = await uow.subagents.list_by_root_task("tenant-other", root_task.id)
        assert isolated == []
