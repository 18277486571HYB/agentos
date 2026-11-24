from __future__ import annotations

import uuid

import pytest

from agentos.application.usage_ledger import save_usage_metrics
from agentos.domain.event import AgentEvent
from agentos.domain.loop import ModelResponse, ToolCall, UsageMetrics, UsageOperation
from agentos.domain.run import AgentStep
from agentos.domain.usage import UsageCategory, UsageRecord
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop


class _Sessions:
    async def get_for_update(self, _session_id: uuid.UUID, _tenant_id: str) -> object:
        return object()


class _Runs:
    def __init__(self) -> None:
        self.steps: list[AgentStep] = []

    async def save_step(self, step: AgentStep) -> None:
        self.steps.append(step)


class _Events:
    def __init__(self) -> None:
        self.events: list[AgentEvent] = []

    async def append(self, event: AgentEvent) -> AgentEvent:
        persisted = event.with_sequence(len(self.events) + 1)
        self.events.append(persisted)
        return persisted


class _Outbox:
    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    async def publish(self, **kwargs: object) -> None:
        self.messages.append(kwargs)


class _Usage:
    def __init__(self) -> None:
        self.records: list[UsageRecord] = []

    async def save(self, record: UsageRecord) -> None:
        self.records.append(record)


class _Uow:
    def __init__(self) -> None:
        self.sessions = _Sessions()
        self.runs = _Runs()
        self.events = _Events()
        self.outbox = _Outbox()
        self.usage = _Usage()
        self.committed = False

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


@pytest.mark.asyncio
async def test_persist_step_writes_provider_token_usage_in_same_transaction() -> None:
    uow = _Uow()
    runner = PersistentAgentLoop(
        uow_factory=lambda: uow,
        model_gateway=object(),
        tool_executor=object(),
        worker_id="worker-1",
    )
    run_id = uuid.uuid4()
    session_id = uuid.uuid4()
    task_id = uuid.uuid4()

    await runner._persist_step(
        run_id=run_id,
        session_id=session_id,
        tenant_id="tenant-1",
        task_id=task_id,
        step_index=0,
        response=ModelResponse(
            content="",
            tool_calls=(
                ToolCall(
                    id="call-1",
                    tool_name="lookup",
                    args={"city": "Shanghai"},
                    arguments_json='{"city":"Shanghai"}',
                ),
            ),
            finish_reason="tool_calls",
            native_finish_reason="tool_calls",
            reasoning_content="planning",
            metadata={"response_id": "resp-1"},
            usage=UsageMetrics(
                provider="new_api",
                input_tokens=11,
                output_tokens=4,
                total_tokens=15,
            ),
        ),
        model_config={"model": "codex/deepseek-flash"},
        agent_id="generic-agent",
    )

    assert uow.committed is True
    assert [record.category for record in uow.usage.records] == [
        UsageCategory.LLM_INPUT_TOKENS,
        UsageCategory.LLM_OUTPUT_TOKENS,
    ]
    assert [record.quantity for record in uow.usage.records] == [11, 4]
    assert {record.correlation_id for record in uow.usage.records} == {f"model:{run_id}:step:0"}
    assert all(record.metadata["provider"] == "new_api" for record in uow.usage.records)
    assert all(record.metadata["total_tokens"] == 15 for record in uow.usage.records)
    event_payload = uow.events.events[0].payload
    assert event_payload["tool_calls"] == [
        {
            "id": "call-1",
            "type": "function",
            "name": "lookup",
            "arguments": {"city": "Shanghai"},
            "arguments_json": '{"city":"Shanghai"}',
        }
    ]
    assert event_payload["reasoning_content"] == "planning"
    assert event_payload["native_finish_reason"] == "tool_calls"
    assert event_payload["metadata"] == {"response_id": "resp-1"}


@pytest.mark.asyncio
async def test_save_usage_metrics_records_operation_aware_partial_usage() -> None:
    uow = _Uow()
    session_id = uuid.uuid4()
    await save_usage_metrics(
        uow,
        usage=UsageMetrics(
            provider="new_api",
            operation=UsageOperation.EMBEDDING,
            input_tokens=12,
            total_tokens=12,
        ),
        tenant_id="tenant-1",
        agent_id="event-indexer",
        session_id=session_id,
        model_id="embedding-v1",
        correlation_id="embedding:event:1",
        metadata={"event_count": 1},
    )

    assert len(uow.usage.records) == 1
    record = uow.usage.records[0]
    assert record.category is UsageCategory.LLM_INPUT_TOKENS
    assert record.quantity == 12
    assert record.model_id == "embedding-v1"
    assert record.metadata["operation"] == UsageOperation.EMBEDDING.value
    assert record.metadata["event_count"] == 1
