"""上下文只由摘要 + 最近窗口 + 当前输入组成，临时检索结果不进后续任务。"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.context_engine import ContextEngine
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole
from agentos.runtime.persistent_agent_loop import _context_policy_from_output

SESSION_ID = uuid.uuid4()
TENANT = "tenant-a"


def _event(
    sequence: int,
    event_type: EventType,
    *,
    payload: dict[str, Any],
    task_id: uuid.UUID | None = None,
    correlation_id: str | None = None,
    step_index: int | None = None,
) -> AgentEvent:
    return AgentEvent.create(
        tenant_id=TENANT,
        session_id=SESSION_ID,
        task_id=task_id,
        event_type=event_type,
        payload=payload,
        correlation_id=correlation_id,
        step_index=step_index,
    ).with_sequence(sequence)


class _Store:
    def __init__(self, events: list[AgentEvent]) -> None:
        self._events = events
        self.appended: list[AgentEvent] = []

    async def load_session_events(self, *args: Any, **kwargs: Any) -> list[AgentEvent]:
        return list(self._events)

    async def append(self, event: AgentEvent, **kwargs: Any) -> AgentEvent:
        self.appended.append(event)
        return event


class _ExplodingRetriever:
    """ContextEngine 不应再自动检索历史；被调用即失败。"""

    async def retrieve(self, **kwargs: Any) -> list[AgentEvent]:
        raise AssertionError("ContextEngine 不应自动调用历史检索")


def _config(**overrides: Any) -> LoopConfig:
    values: dict[str, Any] = {
        "max_tokens_per_step": 1024,
        "context_window_tokens": 128000,
        "context_recent_window": 20,
    }
    values.update(overrides)
    return LoopConfig(**values)


@pytest.mark.asyncio
async def test_old_history_is_not_auto_injected() -> None:
    """装得下的旧历史也不会被自动拼进上下文，历史只能由模型按需检索。"""
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "旧问题"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "旧回答"}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "最新问题"}),
        _event(4, EventType.MODEL_RESPONSE, payload={"content": "最新回答"}),
    ]
    engine = ContextEngine(_Store(events), _ExplodingRetriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id=TENANT,
        query="最新问题",
        loop_config=_config(context_recent_window=1),
        events=events,
    )

    assert [(m.role, m.content) for m in messages] == [
        (MessageRole.USER, "最新问题"),
        (MessageRole.ASSISTANT, "最新回答"),
    ]


@pytest.mark.asyncio
async def test_ephemeral_result_visible_in_current_task_only() -> None:
    task_one = uuid.uuid4()
    task_two = uuid.uuid4()
    call_id = "call-history-1"
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_one, payload={"content": "第一问"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_one,
            payload={"content": "", "tool_calls": [{"id": call_id, "name": "history.search"}]},
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_one,
            correlation_id=call_id,
            payload={
                "tool_call_id": call_id,
                "tool_name": "history.search",
                "output": '{"results": ["片段"]}',
                "context_policy": "ephemeral",
            },
        ),
        _event(
            4,
            EventType.MODEL_RESPONSE,
            task_id=task_one,
            payload={"content": "基于片段回答"},
        ),
        _event(5, EventType.USER_MESSAGE, task_id=task_two, payload={"content": "第二问"}),
    ]
    engine = ContextEngine(_Store(events), _ExplodingRetriever())

    # 当前任务内（task_one）可见。
    current = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id=TENANT,
        query="第一问",
        loop_config=_config(context_recent_window=20),
        events=events,
        current_task_id=task_one,
    )
    assert any(message.role == MessageRole.TOOL for message in current)

    # 后续任务（task_two）里，临时结果与其 tool_calls 都不可见，且消息配对仍合法。
    later = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id=TENANT,
        query="第二问",
        loop_config=_config(context_recent_window=20),
        events=events,
        current_task_id=task_two,
    )
    assert all(message.role != MessageRole.TOOL for message in later)
    assert all(not message.tool_calls for message in later)
    assert [message.content for message in later] == ["第一问", "基于片段回答", "第二问"]


@pytest.mark.asyncio
async def test_normal_tool_result_is_kept() -> None:
    task_one = uuid.uuid4()
    task_two = uuid.uuid4()
    call_id = "call-ops-1"
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_one, payload={"content": "第一问"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_one,
            payload={"content": "", "tool_calls": [{"id": call_id, "name": "ops.list_events"}]},
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_one,
            correlation_id=call_id,
            payload={
                "tool_call_id": call_id,
                "tool_name": "ops.list_events",
                "output": "事件列表",
                "context_policy": "normal",
            },
        ),
        _event(4, EventType.USER_MESSAGE, task_id=task_two, payload={"content": "第二问"}),
    ]
    engine = ContextEngine(_Store(events), _ExplodingRetriever())
    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id=TENANT,
        query="第二问",
        loop_config=_config(context_recent_window=20),
        events=events,
        current_task_id=task_two,
    )
    assert any(message.role == MessageRole.TOOL for message in messages)


def test_context_policy_only_read_from_json_top_level() -> None:
    assert _context_policy_from_output('{"context_policy": "ephemeral", "results": []}') == (
        "ephemeral"
    )
    assert _context_policy_from_output('{"context_policy": "normal"}') == "normal"
    assert _context_policy_from_output('{"context_policy": "bogus"}') is None
    assert _context_policy_from_output("普通文本结果") is None
    assert _context_policy_from_output("{不是合法 JSON") is None
    assert _context_policy_from_output('["ephemeral"]') is None
