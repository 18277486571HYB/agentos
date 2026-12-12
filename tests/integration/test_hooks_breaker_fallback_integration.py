"""Hooks、两段式死循环熔断、模型 Fallback 链与 Sub-Agent Hook 继承真实 PG 集成测试。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any, cast

import asyncpg  # type: ignore[import-untyped]
import pytest

from agentos.application.subagent_service import SubAgentService
from agentos.domain.errors import ExternalDependencyError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import (
    LoopConfig,
    ModelMessage,
    ModelResponse,
    ToolCall,
    ToolResult,
    UsageMetrics,
)
from agentos.domain.ports import UnitOfWork
from agentos.domain.session import Session, SessionStatus
from agentos.domain.subagent import SubAgentMode
from agentos.domain.task import Task
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop, PersistentLoopRequest

_TENANT = "tenant-hooks-int"


class _RecordingToolExecutor:
    """记录被放行执行的真实业务工具调用，并返回可控结果。"""

    def __init__(self, handler: Callable[[ToolCall], ToolResult]) -> None:
        self._handler = handler
        self.executed_calls: list[tuple[str, dict[str, Any]]] = []

    async def execute(self, call: ToolCall, **_: object) -> ToolResult:
        self.executed_calls.append((call.tool_name, dict(call.args)))
        return self._handler(call)


class _ScriptedGateway:
    """支持抛错触发 Fallback 并记录实际完成模型。"""

    def __init__(
        self,
        fn: Callable[[dict[str, Any], list[ModelMessage], int], ModelResponse],
    ) -> None:
        self._fn = fn
        self.calls: list[str] = []

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 60.0,
    ) -> ModelResponse:
        del tools, loop_config, timeout_seconds
        model = str(model_config.get("model", ""))
        self.calls.append(model)
        return self._fn(model_config, messages, len(self.calls))


async def _seed_session_and_task(
    pool: asyncpg.Pool,
    *,
    config: dict[str, Any],
    input_message: str,
) -> tuple[Session, Task]:
    session = Session.create(tenant_id=_TENANT, config=config, user_id="user-hook").with_status(
        SessionStatus.RUNNING
    )
    task = Task.create(tenant_id=_TENANT, session_id=session.id, input_message=input_message)
    with tenant_scope(_TENANT):
        async with PostgresUnitOfWork(pool) as uow:
            await uow.sessions.save(session)
            await uow.tasks.save(task)
            await uow.events.append(
                AgentEvent.create(
                    tenant_id=_TENANT,
                    session_id=session.id,
                    event_type=EventType.USER_MESSAGE,
                    task_id=task.id,
                    payload={"content": input_message},
                )
            )
            await uow.commit()
    return session, task


@pytest.mark.asyncio
async def test_loop_hooks_before_after_and_before_finish_end_to_end(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 before_tool 拦截超额转账、after_tool PII 脱敏与 before_finish 验收打回重答。"""
    session, task = await _seed_session_and_task(
        postgres_pool,
        config={
            "model_config": {"provider": "newapi", "model": "gpt-4o"},
            "tool_names": [],
            "skill_names": [],
            "hooks": {
                "before_tool": [
                    {
                        "tool_pattern": "finance.transfer",
                        "required_args": ["account", "amount"],
                        "numeric_bounds": [{"field": "amount", "min": 1, "max": 5000}],
                        "message": "单笔上限 5000",
                    }
                ],
                "after_tool": [{"tool_pattern": "*", "redact_pii": True}],
                "before_finish": {
                    "required_tools": ["finance.transfer"],
                    "require_json": True,
                    "required_json_fields": ["status"],
                    "max_retries": 2,
                    "on_exhausted": "fail",
                },
            },
        },
        input_message="帮我转账 4000 元",
    )

    executor = _RecordingToolExecutor(
        lambda call: ToolResult(
            tool_call_id=call.id,
            output="转账成功，收款人手机 13800138000",
        )
    )

    turn = {"n": 0}

    def _respond(
        model_config: dict[str, Any], messages: list[ModelMessage], call_num: int
    ) -> ModelResponse:
        del model_config, messages, call_num
        turn["n"] += 1
        usage = UsageMetrics(provider="newapi", input_tokens=10, output_tokens=5)
        if turn["n"] == 1:
            # 第 1 步：超额调用，应被 before_tool 直接拦截，executor 不会执行
            return ModelResponse(
                content="",
                finish_reason="tool_calls",
                tool_calls=(
                    ToolCall(
                        id="c1",
                        tool_name="finance.transfer",
                        args={"account": "A1", "amount": 9000},
                        arguments_json='{"account":"A1","amount":9000}',
                    ),
                ),
                usage=usage,
            )
        if turn["n"] == 2:
            # 第 2 步：改为合法金额，执行并通过 after_tool 脱敏
            return ModelResponse(
                content="",
                finish_reason="tool_calls",
                tool_calls=(
                    ToolCall(
                        id="c2",
                        tool_name="finance.transfer",
                        args={"account": "A1", "amount": 4000},
                        arguments_json='{"account":"A1","amount":4000}',
                    ),
                ),
                usage=usage,
            )
        if turn["n"] == 3:
            # 第 3 步：直接回答非 JSON，应被 before_finish 门禁打回一次
            return ModelResponse(content="已转账", finish_reason="stop", usage=usage)
        # 第 4 步：按验收要求交出结构化 JSON
        return ModelResponse(
            content='{"status": "ok", "amount": 4000}',
            finish_reason="stop",
            usage=usage,
        )

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    loop = PersistentAgentLoop(
        uow_factory=cast(Callable[[], UnitOfWork], _uow_factory),
        model_gateway=_ScriptedGateway(_respond),  # type: ignore[arg-type]
        tool_executor=executor,
        worker_id="w-hook",
    )

    with tenant_scope(_TENANT):
        res = await loop.run(
            PersistentLoopRequest(
                task_id=task.id,
                tenant_id=_TENANT,
                session_id=session.id,
                input_message=task.input_message,
                cancel_event=asyncio.Event(),
            )
        )
        assert res.finish_reason == "stop"
        assert json.loads(res.final_output) == {"status": "ok", "amount": 4000}
        # 只有 c2 真正穿过 before_tool 到达执行器
        assert executor.executed_calls == [("finance.transfer", {"account": "A1", "amount": 4000})]

        async with _uow_factory() as uow:
            events = await uow.events.load_session_events(session.id, _TENANT)
        tool_errors = [e for e in events if e.event_type is EventType.TOOL_ERROR]
        tool_results = [e for e in events if e.event_type is EventType.TOOL_RESULT]
        assert any("上限 5000" in str(e.payload.get("error", "")) for e in tool_errors)
        assert len(tool_results) == 1
        assert "13800138000" not in str(tool_results[0].payload.get("output", ""))
        assert "[已脱敏:PHONE]" in str(tool_results[0].payload.get("output", ""))


@pytest.mark.asyncio
async def test_loop_two_stage_repeat_breaker_and_model_fallback_chain(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证两段式死循环硬熔断 + 主模型故障自动切流到备用模型链。"""
    # 1. 验证两段式硬熔断：threshold=2, breaker_offset=1 => 第 2 次纠偏，第 3 次硬熔断终止
    session1, task1 = await _seed_session_and_task(
        postgres_pool,
        config={
            "model_config": {"provider": "newapi", "model": "primary-m"},
            "tool_names": [],
            "skill_names": [],
            "runtime_policy": {
                "repeat_tool_call_threshold": 2,
                "repeat_tool_call_breaker_offset": 1,
                "max_steps": 10,
            },
        },
        input_message="死循环测试",
    )
    executor = _RecordingToolExecutor(lambda c: ToolResult(tool_call_id=c.id, output="same"))

    def _always_repeat(
        model_config: dict[str, Any], messages: list[ModelMessage], call_num: int
    ) -> ModelResponse:
        del model_config, messages
        return ModelResponse(
            content="",
            finish_reason="tool_calls",
            tool_calls=(
                ToolCall(
                    id=f"rep-{call_num}",
                    tool_name="noop.ping",
                    args={"x": 1},
                    arguments_json='{"x":1}',
                ),
            ),
            usage=UsageMetrics(provider="newapi", input_tokens=5, output_tokens=5),
        )

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    loop1 = PersistentAgentLoop(
        uow_factory=cast(Callable[[], UnitOfWork], _uow_factory),
        model_gateway=_ScriptedGateway(_always_repeat),  # type: ignore[arg-type]
        tool_executor=executor,
        worker_id="w-brk",
    )
    with tenant_scope(_TENANT):
        res1 = await loop1.run(
            PersistentLoopRequest(
                task_id=task1.id,
                tenant_id=_TENANT,
                session_id=session1.id,
                input_message=task1.input_message,
                cancel_event=asyncio.Event(),
            )
        )
        assert res1.finish_reason == "repeat_tool_call_breaker"
        assert "死循环硬熔断" in (res1.error_message or "")
        assert res1.steps_executed == 3

    # 2. 验证模型 Fallback 链：主模型限流 429 后无感切换至 backup-claude，且 Usage 记录真实完成模型
    session2, task2 = await _seed_session_and_task(
        postgres_pool,
        config={
            "model_config": {"provider": "newapi", "model": "primary-m"},
            "tool_names": [],
            "skill_names": [],
            "runtime_policy": {
                "fallback_models": ["backup-claude"],
            },
        },
        input_message="容灾切流测试",
    )

    def _fail_primary(
        model_config: dict[str, Any], messages: list[ModelMessage], call_num: int
    ) -> ModelResponse:
        del messages, call_num
        if model_config.get("model") == "primary-m":
            raise ExternalDependencyError("newapi", status_code=429, retryable=True)
        return ModelResponse(
            content="已由备用模型完成响应",
            finish_reason="stop",
            usage=UsageMetrics(provider="newapi", input_tokens=15, output_tokens=8),
        )

    gw2 = _ScriptedGateway(_fail_primary)
    loop2 = PersistentAgentLoop(
        uow_factory=cast(Callable[[], UnitOfWork], _uow_factory),
        model_gateway=gw2,  # type: ignore[arg-type]
        tool_executor=executor,
        worker_id="w-fb",
    )
    with tenant_scope(_TENANT):
        res2 = await loop2.run(
            PersistentLoopRequest(
                task_id=task2.id,
                tenant_id=_TENANT,
                session_id=session2.id,
                input_message=task2.input_message,
                cancel_event=asyncio.Event(),
            )
        )
        assert res2.finish_reason == "stop"
        assert res2.final_output == "已由备用模型完成响应"
        assert gw2.calls == ["primary-m", "backup-claude"]

        async with _uow_factory() as uow:
            usage_events = [
                e
                for e in await uow.events.load_session_events(session2.id, _TENANT)
                if e.event_type is EventType.USAGE_RECORDED
            ]
        assert len(usage_events) == 1
        assert usage_events[0].payload["model_id"] == "backup-claude"


@pytest.mark.asyncio
async def test_subagent_inherits_tool_hooks_but_strips_before_finish_in_pg(
    postgres_pool: asyncpg.Pool,
) -> None:
    """验证 SubAgentService 在真实 PG 中自动继承 before_tool / after_tool 并剥离 before_finish。"""

    def _uow_factory() -> PostgresUnitOfWork:
        return PostgresUnitOfWork(postgres_pool)

    parent_hooks = {
        "before_tool": [{"tool_pattern": "finance.*", "required_args": ["amount"]}],
        "after_tool": [{"tool_pattern": "*", "redact_pii": True}],
        "before_finish": {"require_json": True, "required_json_fields": ["final"]},
    }
    parent_sess, parent_task = await _seed_session_and_task(
        postgres_pool,
        config={
            "model_config": {"model": "main-m"},
            "hooks": parent_hooks,
        },
        input_message="派生专员",
    )
    with tenant_scope(_TENANT):
        svc = SubAgentService(_uow_factory)  # type: ignore[arg-type]
        delegation = await svc.delegate_or_spawn(
            tenant_id=_TENANT,
            user_id="user-hook",
            parent_session_id=parent_sess.id,
            parent_task_id=parent_task.id,
            parent_tool_call_id="call-inherit-1",
            parent_model_config={"model": "main-m"},
            parent_runtime_policy={"max_spawn_depth": 2},
            parent_loop_config=LoopConfig(max_spawn_depth=2),
            parent_tool_names=["finance.transfer"],
            parent_skill_names=[],
            parent_spawn_depth=0,
            root_task_id=parent_task.id,
            root_session_id=parent_sess.id,
            mode=SubAgentMode.DELEGATE,
            role="财务核查专员",
            prompt="核查流水",
            parent_hooks=parent_hooks,
        )
        async with _uow_factory() as uow:
            child_sess = await uow.sessions.get(delegation.child_session_id, _TENANT)
        assert child_sess is not None
        child_hooks = child_sess.config.get("hooks")
        assert isinstance(child_hooks, dict)
        assert len(child_hooks["before_tool"]) == 1
        assert child_hooks["before_tool"][0]["tool_pattern"] == "finance.*"
        assert len(child_hooks["after_tool"]) == 1
        assert child_hooks["after_tool"][0]["redact_pii"] is True
        assert child_hooks["before_finish"] is None
