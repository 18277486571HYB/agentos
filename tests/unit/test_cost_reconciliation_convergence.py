"""CostReconciler 失败收敛单元测试：窗口外的调用被标记为费用未知（终态）。

不触真实数据库/New API：用内存 UoW + 假 cost_lookup 驱动
reconcile_once 的清扫路径，验证：
- 窗口外仍无费用的调用写入 llm_cost_unresolved 终态并补发 unresolved 事件；
- 窗口外的调用不再进入 pending 候选（不重复处理）；
- 费用保持未知（cost_micro_usd=None），绝不伪造为 0。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

import pytest

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.usage import CostReconciliationItem, UsageCategory, UsageRecord
from agentos.worker.cost_reconciler import CostReconciler


@dataclass
class _UsageRepo:
    saved: list[UsageRecord] = field(default_factory=list)

    async def save(self, record: UsageRecord) -> None:
        self.saved.append(record)


@dataclass
class _EventStore:
    appended: list[AgentEvent] = field(default_factory=list)

    async def append(self, event: AgentEvent) -> AgentEvent:
        self.appended.append(event)
        return event


@dataclass
class _Uow:
    usage: _UsageRepo
    events: _EventStore

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None


class _ControlRepo:
    """控制通道视角：由测试预置 pending / expired 列表。"""

    def __init__(
        self,
        *,
        pending: list[CostReconciliationItem],
        expired: list[CostReconciliationItem],
    ) -> None:
        self.pending = pending
        self.expired = expired
        self.pending_calls = 0
        self.expired_calls = 0

    async def list_pending_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        self.pending_calls += 1
        return self.pending

    async def list_expired_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        self.expired_calls += 1
        return self.expired


class _Lookup:
    """假回查：永远查不到（驱动 unresolved 路径）。"""

    async def lookup_cost_micro_usd(self, request_id: str) -> int | None:
        return None


def _item(tenant_id: str = "tenant-a") -> CostReconciliationItem:
    return CostReconciliationItem(
        tenant_id=tenant_id,
        agent_id="agent-1",
        session_id=uuid.uuid4(),
        task_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        model_id="codex/deepseek-flash",
        correlation_id=f"model:{uuid.uuid4()}:step:0",
        step_index=0,
        input_tokens=10,
        output_tokens=5,
        total_tokens=15,
        request_id="req-1",
    )


@pytest.mark.asyncio
async def test_expired_item_marked_unresolved_with_event() -> None:
    usage = _UsageRepo()
    events = _EventStore()
    control = _ControlRepo(pending=[], expired=[_item()])
    lookups: list[str] = []

    class _RecordingLookup(_Lookup):
        async def lookup_cost_micro_usd(self, request_id: str) -> int | None:
            lookups.append(request_id)
            return None

    reconciler = CostReconciler(
        uow_factory=lambda: _Uow(usage, events),
        cost_lookup=_RecordingLookup(),  # type: ignore[arg-type]
        control_uow_factory=lambda: _UowForControl(control),  # type: ignore[arg-type]
        window_seconds=60.0,
    )

    processed = await reconciler.reconcile_once()

    # 过期项写入终态标记；pending 为空不再回查 New API。
    assert processed == 0
    assert lookups == []
    unresolved = [r for r in usage.saved if r.category == UsageCategory.LLM_COST_UNRESOLVED]
    assert len(unresolved) == 1
    record = unresolved[0]
    assert record.unit_cost_micro_usd == 0
    assert record.metadata["reason"] == "reconciliation_window_expired"
    # 补发 unresolved 事件：费用未知（None），不是 0。
    usage_events = [e for e in events.appended if e.event_type == EventType.USAGE_RECORDED]
    assert len(usage_events) == 1
    payload: dict[str, Any] = usage_events[0].payload
    assert payload["cost_status"] == "unresolved"
    assert payload["cost_micro_usd"] is None
    assert payload["total_tokens"] == 15


@pytest.mark.asyncio
async def test_expired_item_not_requeried_after_marked() -> None:
    """清扫发生后，已标记的调用不再进任何候选（账本收敛）。"""
    usage = _UsageRepo()
    events = _EventStore()
    control = _ControlRepo(pending=[], expired=[_item()])
    reconciler = CostReconciler(
        uow_factory=lambda: _Uow(usage, events),
        cost_lookup=_Lookup(),  # type: ignore[arg-type]
        control_uow_factory=lambda: _UowForControl(control),  # type: ignore[arg-type]
        window_seconds=60.0,
    )
    await reconciler.reconcile_once()
    # 模拟 SQL 的终态排除：清扫后 expired 列表清空（真实 SQL 由 NOT EXISTS 保证）。
    control.expired = []
    await reconciler.reconcile_once()
    unresolved = [r for r in usage.saved if r.category == UsageCategory.LLM_COST_UNRESOLVED]
    assert len(unresolved) == 1


@pytest.mark.asyncio
async def test_pending_item_within_window_still_queried() -> None:
    """窗口内的候选照常回查（原有行为不受清扫影响）。"""
    usage = _UsageRepo()
    events = _EventStore()
    control = _ControlRepo(pending=[_item()], expired=[])
    lookups: list[str] = []

    class _RecordingLookup(_Lookup):
        async def lookup_cost_micro_usd(self, request_id: str) -> int | None:
            lookups.append(request_id)
            return None

    reconciler = CostReconciler(
        uow_factory=lambda: _Uow(usage, events),
        cost_lookup=_RecordingLookup(),  # type: ignore[arg-type]
        control_uow_factory=lambda: _UowForControl(control),  # type: ignore[arg-type]
        window_seconds=1800.0,
    )
    processed = await reconciler.reconcile_once()
    assert processed == 0
    assert lookups == ["req-1"]
    assert usage.saved == []


@dataclass
class _UowForControl:
    repo: _ControlRepo

    async def __aenter__(self) -> _UowForControl:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def commit(self) -> None:
        return None

    @property
    def usage(self) -> _ControlRepo:
        return self.repo
