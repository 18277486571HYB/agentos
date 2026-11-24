from __future__ import annotations

import asyncio
import uuid
from collections.abc import Sequence

import pytest

from agentos.application.ports.tool_executor import ToolExecutorError
from agentos.domain.loop import (
    LoopConfig,
    MessageRole,
    ModelMessage,
    ModelResponse,
    ToolCall,
    ToolResult,
)
from agentos.runtime.context import AgentContext
from agentos.runtime.loop import InMemoryAgentLoop


class _Provider:
    def __init__(self, responses: Sequence[ModelResponse]) -> None:
        self.responses = list(responses)
        self.calls: list[list[ModelMessage]] = []

    async def complete(
        self,
        messages: list[ModelMessage],
        _config: LoopConfig,
    ) -> ModelResponse:
        self.calls.append(messages)
        return self.responses.pop(0)


class _Tools:
    def __init__(
        self, *, delays: dict[str, float] | None = None, failing: set[str] | None = None
    ) -> None:
        self.delays = delays or {}
        self.failing = failing or set()
        self.calls: list[ToolCall] = []

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
    ) -> ToolResult:
        del tenant_id, run_id, step_id, timeout_seconds
        self.calls.append(call)
        await asyncio.sleep(self.delays.get(call.tool_name, 0))
        if call.tool_name in self.failing:
            raise ToolExecutorError(f"{call.tool_name} unavailable")
        return ToolResult(tool_call_id=call.id, output=f"result:{call.tool_name}")


def _context(*, max_steps: int = 5, threshold: int = 3) -> AgentContext:
    return AgentContext.create(
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        config=LoopConfig(max_steps=max_steps, repeat_tool_call_threshold=threshold),
    ).with_user_message("perform the requested action")


@pytest.mark.asyncio
async def test_agent_loop_preserves_empty_assistant_tool_call_message() -> None:
    call = ToolCall(
        id="call-1",
        tool_name="lookup",
        args={"city": "Shanghai"},
        arguments_json='{"city":"Shanghai"}',
    )
    provider = _Provider(
        [
            ModelResponse(content="", tool_calls=(call,), finish_reason="tool_calls"),
            ModelResponse(content="The lookup is complete."),
        ]
    )
    tools = _Tools()

    result = await InMemoryAgentLoop(provider, tools).run(_context())

    assert result.finish_reason == "stop"
    assert result.final_output == "The lookup is complete."
    assert len(provider.calls) == 2
    second_request = provider.calls[1]
    assert second_request[1].role is MessageRole.ASSISTANT
    assert second_request[1].tool_calls == (call,)
    assert second_request[2].role is MessageRole.TOOL
    assert second_request[2].tool_call_id == "call-1"
    assert second_request[2].content == "result:lookup"


@pytest.mark.asyncio
async def test_agent_loop_keeps_parallel_tool_results_in_declared_order() -> None:
    calls = (
        ToolCall(id="call-a", tool_name="slow", args={}),
        ToolCall(id="call-b", tool_name="fast", args={}),
    )
    provider = _Provider(
        [
            ModelResponse(content="", tool_calls=calls, finish_reason="tool_calls"),
            ModelResponse(content="Both tools completed."),
        ]
    )
    tools = _Tools(delays={"slow": 0.02, "fast": 0})

    result = await InMemoryAgentLoop(provider, tools).run(_context())

    assert result.finish_reason == "stop"
    assert [message.tool_call_id for message in provider.calls[1][2:]] == [
        "call-a",
        "call-b",
    ]


@pytest.mark.asyncio
async def test_agent_loop_exposes_tool_failure_to_follow_up_model_call() -> None:
    call = ToolCall(id="call-fail", tool_name="unavailable", args={})
    provider = _Provider(
        [
            ModelResponse(content="", tool_calls=(call,), finish_reason="tool_calls"),
            ModelResponse(content="I could not use that tool, so I stopped safely."),
        ]
    )
    tools = _Tools(failing={"unavailable"})

    result = await InMemoryAgentLoop(provider, tools).run(_context())

    assert result.finish_reason == "stop"
    assert provider.calls[1][2].content == "[error] unavailable unavailable"
    assert result.final_output.startswith("I could not use")


@pytest.mark.asyncio
async def test_agent_loop_reports_non_converging_repeated_tool_calls() -> None:
    call = ToolCall(id="same-call", tool_name="lookup", args={"city": "Shanghai"})
    provider = _Provider(
        [
            ModelResponse(content="", tool_calls=(call,), finish_reason="tool_calls"),
            ModelResponse(content="", tool_calls=(call,), finish_reason="tool_calls"),
            ModelResponse(content="", tool_calls=(call,), finish_reason="tool_calls"),
        ]
    )
    tools = _Tools()

    result = await InMemoryAgentLoop(provider, tools).run(_context(max_steps=3, threshold=2))

    assert result.finish_reason == "max_steps"
    assert result.error_message is not None
    assert "重复请求工具未收敛" in result.error_message
    assert len(provider.calls) == 3
