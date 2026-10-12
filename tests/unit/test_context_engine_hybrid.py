from __future__ import annotations

import uuid

import pytest

from agentos.application.context_engine import ContextEngine
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole


def _event(
    sequence: int,
    event_type: EventType,
    *,
    payload: dict[str, object],
    task_id: uuid.UUID | None = None,
    correlation_id: str | None = None,
) -> AgentEvent:
    return AgentEvent.create(
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        task_id=task_id,
        event_type=event_type,
        payload=payload,
        correlation_id=correlation_id,
    ).with_sequence(sequence)


SESSION_ID = uuid.uuid4()


class _Store:
    def __init__(self, events: list[AgentEvent]) -> None:
        self.events = events

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        assert session_id == SESSION_ID
        assert tenant_id == "tenant-a"
        return self.events


class _Retriever:
    def __init__(
        self, events: list[AgentEvent] | None = None, error: Exception | None = None
    ) -> None:
        self.events = events or []
        self.error = error
        self.calls: list[dict[str, object]] = []

    async def retrieve(self, **kwargs: object) -> list[AgentEvent]:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.events


@pytest.mark.asyncio
async def test_build_context_merges_retrieval_and_recent_events_by_sequence() -> None:
    task_one = uuid.uuid4()
    task_two = uuid.uuid4()
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_one, payload={"content": "first"}),
        _event(2, EventType.MODEL_RESPONSE, task_id=task_one, payload={"content": "answer"}),
        _event(3, EventType.USER_MESSAGE, task_id=task_two, payload={"content": "second"}),
        _event(4, EventType.MODEL_RESPONSE, task_id=task_two, payload={"content": "latest"}),
    ]
    retriever = _Retriever(events=[events[0], events[1], events[2]])
    engine = ContextEngine(_Store(events), retriever)

    context = await engine.build(
        instructions="system instructions",
        model_config={},
        loop_config=LoopConfig(context_recent_window=1),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="semantic rewrite",
        current_input="second",
    )

    assert [message.role for message in context.messages] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]
    assert [message.content for message in context.messages] == [
        "first",
        "answer",
        "second",
        "latest",
    ]
    assert retriever.calls == [
        {
            "query": "semantic rewrite",
            "session_id": SESSION_ID,
            "tenant_id": "tenant-a",
            "max_sequence": 2,
            "top_k": 10,
        }
    ]


@pytest.mark.asyncio
async def test_build_context_replays_assistant_tool_calls_before_results() -> None:
    task_id = uuid.uuid4()
    events = [
        _event(
            1,
            EventType.USER_MESSAGE,
            task_id=task_id,
            payload={"content": "find the city"},
        ),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={
                "content": "",
                "finish_reason": "tool_calls",
                "tool_calls": [
                    {
                        "id": "call-b",
                        "type": "function",
                        "name": "time",
                        "arguments": {},
                    },
                    {
                        "id": "call-a",
                        "type": "function",
                        "name": "lookup",
                        "arguments": {"city": "Shanghai"},
                    },
                ],
                "reasoning_content": "planning",
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-a",
            payload={"tool_call_id": "call-a", "tool_name": "lookup", "output": "result-a"},
        ),
        _event(
            4,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-b",
            payload={"tool_call_id": "call-b", "tool_name": "time", "output": "result-b"},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="find the city",
        loop_config=LoopConfig(context_recent_window=4),
    )

    assert [message.role for message in messages] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.TOOL,
        MessageRole.TOOL,
    ]
    assistant = messages[1]
    assert [call.id for call in assistant.tool_calls] == ["call-b", "call-a"]
    assert assistant.reasoning_content == "planning"
    assert [message.tool_call_id for message in messages[2:]] == ["call-b", "call-a"]
    assert [message.content for message in messages[2:]] == ["result-b", "result-a"]
    task_id = uuid.uuid4()
    events = [
        _event(
            1,
            EventType.TASK_CREATED,
            task_id=task_id,
            payload={"input_message": "legacy input"},
        ),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={"content": "legacy answer"},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="legacy input",
        loop_config=LoopConfig(context_recent_window=2),
        current_input="legacy input",
    )

    assert [(message.role, message.content) for message in messages] == [
        (MessageRole.USER, "legacy input"),
        (MessageRole.ASSISTANT, "legacy answer"),
    ]


@pytest.mark.asyncio
async def test_retrieval_failure_keeps_recent_and_middle_fallback() -> None:
    events = [
        _event(i, EventType.USER_MESSAGE, payload={"content": f"message-{i}"}) for i in range(1, 4)
    ]
    retriever = _Retriever(error=RuntimeError("ES unavailable"))
    engine = ContextEngine(_Store(events), retriever)

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="message",
        loop_config=LoopConfig(context_recent_window=1, context_retrieval_top_k=1),
    )

    assert [message.content for message in messages] == ["message-2", "message-3"]
