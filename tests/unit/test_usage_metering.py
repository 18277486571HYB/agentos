"""用量计量：工具调用次数写入执行链 + 查询服务透传口径。

AgentOS 只提供计量事实：
- 模型费用来自 New API（llm_cost），不自行定价；
- 工具只记录次数（每次执行一条 tool_call），不记录金额。

这两条是业务侧对接计费的前提，必须有稳定覆盖。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from agentos.application.usage_query_service import UsageQueryService
from agentos.domain.event import AgentEvent
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.usage import (
    ToolUsageSummary,
    UsageCategory,
    UsageModelSummary,
    UsageRecord,
    UsageRecordPage,
    UsageSummary,
)
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop


class _Sessions:
    async def get_for_update(self, _session_id: uuid.UUID, _tenant_id: str) -> object:
        return object()


class _Operations:
    def __init__(self) -> None:
        self.saved: list[Any] = []

    async def save(self, operation: Any) -> None:
        self.saved.append(operation)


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


class _Usage:
    def __init__(self) -> None:
        self.records: list[UsageRecord] = []

    async def save(self, record: UsageRecord) -> None:
        self.records.append(record)


class _Uow:
    def __init__(self) -> None:
        self.sessions = _Sessions()
        self.operations = _Operations()
        self.events = _Events()
        self.outbox = _Outbox()
        self.usage = _Usage()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None


class _ToolExecutor:
    def __init__(self, *, error: Exception | None = None) -> None:
        self._error = error

    async def execute(self, call: ToolCall, **_kwargs: object) -> ToolResult:
        if self._error is not None:
            raise self._error
        return ToolResult(tool_call_id=call.id, output="ok")


async def _run_tool(
    *,
    error: Exception | None = None,
) -> tuple[_Uow, ToolCall]:
    uow = _Uow()
    runner = PersistentAgentLoop(
        uow_factory=lambda: uow,
        model_gateway=object(),
        tool_executor=_ToolExecutor(error=error),
        worker_id="worker-1",
    )
    call = ToolCall(id="call-1", tool_name="document.read", args={}, arguments_json="{}")
    await runner._execute_one_tool(
        run_id=uuid.uuid4(),
        session_id=uuid.uuid4(),
        tenant_id="tenant-1",
        task_id=uuid.uuid4(),
        agent_id="generic-agent",
        step_index=0,
        tool_call=call,
        timeout_seconds=5.0,
        cancel_event=__import__("asyncio").Event(),
    )
    return uow, call


@pytest.mark.asyncio
async def test_successful_tool_call_writes_one_tool_usage_record() -> None:
    uow, call = await _run_tool()

    tool_records = [r for r in uow.usage.records if r.category is UsageCategory.TOOL_CALL]
    assert len(tool_records) == 1
    record = tool_records[0]
    assert record.quantity == 1
    assert record.agent_id == "generic-agent"
    assert record.metadata["tool_name"] == call.tool_name
    assert record.metadata["logical_call_id"] == call.id
    assert record.metadata["status"] == "success"
    # 每次尝试一条记录，幂等键是本次执行的 operation_id。
    assert record.correlation_id == f"tool:{record.metadata['operation_id']}"


@pytest.mark.asyncio
async def test_unknown_tool_result_is_recorded_with_unknown_status() -> None:
    from agentos.application.ports.tool_executor import ToolExecutorError

    uow, _ = await _run_tool(error=ToolExecutorError("timeout"))

    tool_records = [r for r in uow.usage.records if r.category is UsageCategory.TOOL_CALL]
    assert len(tool_records) == 1
    # 超时无法证明副作用未发生，按 UNKNOWN 记账（业务侧可据此区分计费口径）。
    assert tool_records[0].metadata["status"] == "unknown"


class _SummaryUsage:
    def __init__(self) -> None:
        self.summary = UsageSummary(
            tenant_id="tenant-1",
            since=datetime(2026, 10, 1, tzinfo=UTC),
            input_tokens=1200,
            output_tokens=800,
            tool_calls=3,
            cost_micro_usd=12345,
            cost_records=2,
            unresolved_cost_records=1,
            record_count=8,
            model_count=1,
            models=(
                UsageModelSummary(
                    model_id="gpt-5.6-sol",
                    input_tokens=1200,
                    output_tokens=800,
                    cost_micro_usd=12345,
                    unresolved_cost_records=1,
                ),
            ),
        )
        self.calls: list[dict[str, Any]] = []

    async def summarize_usage(self, tenant_id: str, **kwargs: Any) -> UsageSummary:
        self.calls.append({"tenant_id": tenant_id, **kwargs})
        return self.summary

    async def summarize_tools(self, tenant_id: str, **kwargs: Any) -> list[ToolUsageSummary]:
        self.calls.append({"tenant_id": tenant_id, **kwargs})
        return [
            ToolUsageSummary(
                tool_name="document.read",
                attempts=3,
                logical_calls=2,
                success=2,
                failed=0,
                unknown=1,
            )
        ]

    async def list_records(self, tenant_id: str, **kwargs: Any) -> UsageRecordPage:
        self.calls.append({"tenant_id": tenant_id, **kwargs})
        return UsageRecordPage(items=(), total=0)


class _QueryUow:
    def __init__(self, usage: _SummaryUsage) -> None:
        self.usage = usage

    async def __aenter__(self) -> _QueryUow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


@pytest.mark.asyncio
async def test_usage_summary_merges_model_cost_and_tool_counts() -> None:
    usage = _SummaryUsage()
    service = UsageQueryService(uow_factory=lambda: _QueryUow(usage))

    summary = await service.summarize(tenant_id="tenant-1")

    assert summary.cost_micro_usd == 12345
    assert summary.tools[0].attempts == 3
    assert summary.tools[0].logical_calls == 2
    # 工具明细不携带任何金额字段，AgentOS 不做定价。
    assert not hasattr(summary.tools[0], "cost_micro_usd")


@pytest.mark.asyncio
async def test_usage_summary_defaults_to_last_24_hours() -> None:
    usage = _SummaryUsage()
    service = UsageQueryService(uow_factory=lambda: _QueryUow(usage))

    await service.summarize(tenant_id="tenant-1")

    window_start = usage.calls[0]["since"]
    assert window_start.tzinfo is not None
    delta = datetime.now(UTC) - window_start
    assert 23.9 * 3600 < delta.total_seconds() < 24.1 * 3600
