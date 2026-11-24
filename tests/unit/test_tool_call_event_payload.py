"""SSE 契约测试：确认控制台展示工具调用所依赖的事件 payload 形状。

控制台不消费独立的 tool_call 事件（运行时不发出），工具名与参数只能从
MODEL_RESPONSE 的 tool_calls[] 取，并用 id / tool_call_id 与 TOOL_RESULT 配对。
这里锁住该契约，避免运行时改动悄悄破坏前端展示。
"""

from __future__ import annotations

import uuid

import pytest

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import ModelResponse, ToolCall
from agentos.domain.run import AgentStep
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop


class _Sessions:
    async def get_for_update(self, _session_id: uuid.UUID, _tenant_id: str) -> object:
        return object()


class _Runs:
    async def save_step(self, _step: AgentStep) -> None:
        return None


class _Events:
    def __init__(self) -> None:
        self.events: list[AgentEvent] = []

    async def append(self, event: AgentEvent) -> AgentEvent:
        persisted = event.with_sequence(len(self.events) + 1)
        self.events.append(persisted)
        return persisted


class _Outbox:
    async def publish(self, **_kwargs: object) -> None:
        return None


class _Uow:
    def __init__(self) -> None:
        self.sessions = _Sessions()
        self.runs = _Runs()
        self.events = _Events()
        self.outbox = _Outbox()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None


@pytest.mark.asyncio
async def test_model_response_event_carries_tool_call_name_and_arguments() -> None:
    uow = _Uow()
    runner = PersistentAgentLoop(
        uow_factory=lambda: uow,
        model_gateway=object(),
        tool_executor=object(),
        worker_id="worker-1",
    )

    await runner._persist_step(
        run_id=uuid.uuid4(),
        session_id=uuid.uuid4(),
        tenant_id="tenant-1",
        task_id=uuid.uuid4(),
        step_index=0,
        response=ModelResponse(
            content="",
            tool_calls=(
                ToolCall(
                    id="call-abc",
                    tool_name="document.read_attachment",
                    args={"attachment_id": "att-1", "max_chars": 20000},
                    arguments_json='{"attachment_id":"att-1","max_chars":20000}',
                ),
            ),
            finish_reason="tool_calls",
            native_finish_reason="tool_calls",
            reasoning_content="先读取附件",
        ),
        model_config={"model": "codex/deepseek-flash"},
    )

    model_events = [e for e in uow.events.events if e.event_type == EventType.MODEL_RESPONSE]
    assert len(model_events) == 1
    raw_calls = model_events[0].payload["tool_calls"]
    assert isinstance(raw_calls, list) and len(raw_calls) == 1
    call = raw_calls[0]
    # 控制台从 name/arguments 渲染工具卡片参数，用 id 与 TOOL_RESULT 配对。
    assert call["id"] == "call-abc"
    assert call["name"] == "document.read_attachment"
    assert call["arguments"] == {"attachment_id": "att-1", "max_chars": 20000}
    assert call["arguments_json"] == '{"attachment_id":"att-1","max_chars":20000}'


def test_tool_call_payload_roundtrips_for_context_replay() -> None:
    original = ToolCall(
        id="call-1",
        tool_name="document.read_attachment",
        args={"attachment_id": "att-1"},
        arguments_json='{"attachment_id":"att-1"}',
    )
    restored = ToolCall.from_payload(original.to_payload())
    assert restored is not None
    assert restored.id == original.id
    assert restored.tool_name == original.tool_name
    assert restored.args == original.args
