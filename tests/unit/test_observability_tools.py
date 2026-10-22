"""可观测性格式化与内置 ops 工具单元测试。

覆盖：
1. 参数收敛（limit / offset / payload 长度）与时间参数解析（ISO、日期、相对窗口）。
2. 列表渲染的分页尾注、空结果提示与超长字段截断。
3. 事件详情渲染。
4. ops 工具在真实 ToolInvocationContext 下的租户绑定与结果文本
   （用假 UoW 验证查询参数透传，不连数据库）。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from agentos.application.observability_queries import (
    MAX_LIST_LIMIT,
    clamp_limit,
    clamp_offset,
    clamp_payload_chars,
    format_event_detail,
    format_events_page,
    format_sessions_page,
    format_tasks_page,
    parse_time_bound,
)
from agentos.domain.admin_view import (
    AdminEventSummary,
    AdminPageView,
    AdminSessionSummary,
    AdminTaskSummary,
)
from agentos.domain.event import AgentEvent, EventType
from agentos.infrastructure.tools import ops_tools
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

# ---------------------------------------------------------------------------
# 参数规范化
# ---------------------------------------------------------------------------


def test_clamp_limit_defaults_and_bounds() -> None:
    assert clamp_limit(None) == 20
    assert clamp_limit("abc") == 20
    assert clamp_limit(0) == 1
    assert clamp_limit(999) == MAX_LIST_LIMIT
    assert clamp_limit(7) == 7


def test_clamp_offset_rejects_negative_and_garbage() -> None:
    assert clamp_offset(-5) == 0
    assert clamp_offset("x") == 0
    assert clamp_offset("12") == 12


def test_clamp_payload_chars_bounds() -> None:
    assert clamp_payload_chars(None) == 4000
    assert clamp_payload_chars(1) == 200
    assert clamp_payload_chars(10**9) == 20000


def test_parse_time_bound_accepts_iso_date_and_relative() -> None:
    now = datetime(2026, 10, 19, 12, 0, tzinfo=UTC)
    assert parse_time_bound("2026-10-19T10:00:00Z") == datetime(2026, 10, 19, 10, 0, tzinfo=UTC)
    assert parse_time_bound("2026-10-18") == datetime(2026, 10, 18, 0, 0, tzinfo=UTC)
    assert parse_time_bound("2h", now=now) == datetime(2026, 10, 19, 10, 0, tzinfo=UTC)
    assert parse_time_bound("3d", now=now) == datetime(2026, 10, 16, 12, 0, tzinfo=UTC)
    assert parse_time_bound("不是时间") is None
    assert parse_time_bound("") is None


# ---------------------------------------------------------------------------
# 渲染
# ---------------------------------------------------------------------------


def _event(
    index: int = 1, *, preview: str = '{"error":"boom"}', size: int = 0
) -> AdminEventSummary:
    return AdminEventSummary(
        id=uuid.UUID(int=index),
        session_id=uuid.UUID(int=100 + index),
        sequence=index,
        event_type="task_failed",
        occurred_at=datetime(2026, 10, 19, 10, index, tzinfo=UTC),
        payload_preview=preview,
        payload_size=size,
    )


def test_events_page_has_footer_with_next_offset() -> None:
    page = AdminPageView(items=[_event(1), _event(2)], total=5)
    text = format_events_page(page, offset=0)
    assert "共 5 条" in text
    assert "offset=2" in text
    assert "还有 3 条" in text
    assert "task_failed" in text
    assert "payload_chars=" in text


def test_events_page_hides_payload_unless_requested() -> None:
    page = AdminPageView(items=[_event(1, preview='{"error":"boom"}', size=16)], total=1)
    default = format_events_page(page, offset=0)
    assert "payload_chars=16" in default
    assert '{"error":"boom"}' not in default
    assert "ops.get_event" in default

    with_payload = format_events_page(page, offset=0, include_payload=True)
    assert '{"error":"boom"}' in with_payload


def test_events_page_last_page_and_empty_hint() -> None:
    page = AdminPageView(items=[_event(1)], total=1)
    assert "已到末页" in format_events_page(page, offset=0)

    empty = format_events_page(AdminPageView(items=[], total=0), offset=0)
    assert "共 0 条" in empty
    assert "ops.list_failed_tasks" in empty


def test_events_preview_is_truncated_with_original_length() -> None:
    page = AdminPageView(items=[_event(1, preview="x" * 800)], total=1)
    text = format_events_page(page, offset=0, include_payload=True)
    assert "已截断，原长 800 字符" in text


def test_tasks_page_prioritises_error_and_hides_previews_by_default() -> None:
    task = AdminTaskSummary(
        id=uuid.UUID(int=7),
        session_id=uuid.UUID(int=8),
        agent_run_id=None,
        status="failed",
        input_preview="写一份周报",
        output_preview=None,
        error_message="model timeout",
        created_at=datetime(2026, 10, 19, 9, 0, tzinfo=UTC),
        updated_at=datetime(2026, 10, 19, 9, 1, tzinfo=UTC),
        finished_at=datetime(2026, 10, 19, 9, 1, tzinfo=UTC),
    )
    page = AdminPageView(items=[task], total=1)
    default = format_tasks_page(page, offset=0)
    assert "status=failed" in default
    assert "error: model timeout" in default
    assert "input:" not in default

    with_preview = format_tasks_page(page, offset=0, include_preview=True)
    assert "input: 写一份周报" in with_preview


def test_sessions_page_renders_title_and_status() -> None:
    session = AdminSessionSummary(
        id=uuid.UUID(int=9),
        user_id="u1",
        title="基座调试会话",
        status="active",
        created_at=datetime(2026, 10, 19, 8, 0, tzinfo=UTC),
        updated_at=datetime(2026, 10, 19, 8, 5, tzinfo=UTC),
    )
    text = format_sessions_page(AdminPageView(items=[session], total=1), offset=0)
    assert "基座调试会话" in text
    assert "status=active" in text


def test_event_detail_truncates_payload() -> None:
    event = AgentEvent(
        id=uuid.UUID(int=1),
        tenant_id="tenant-a",
        session_id=uuid.UUID(int=2),
        task_id=None,
        event_type=EventType.TASK_FAILED,
        payload={"stack": "y" * 500},
        schema_version=1,
        sequence=3,
        step_index=None,
        correlation_id=None,
        occurred_at=datetime(2026, 10, 19, 10, 0, tzinfo=UTC),
    )
    text = format_event_detail(event, max_chars=200)
    assert "event_id=" in text
    assert "已截断" in text


# ---------------------------------------------------------------------------
# ops 工具（假 UoW，不连数据库）
# ---------------------------------------------------------------------------


class _AdminQueries:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def list_events(self, **kwargs: Any) -> AdminPageView[AdminEventSummary]:
        self.calls.append(("events", kwargs))
        return AdminPageView(items=[_event(1)], total=1)

    async def list_tasks(self, **kwargs: Any) -> AdminPageView[AdminTaskSummary]:
        self.calls.append(("tasks", kwargs))
        return AdminPageView(items=[], total=0)

    async def list_sessions(self, **kwargs: Any) -> AdminPageView[AdminSessionSummary]:
        self.calls.append(("sessions", kwargs))
        return AdminPageView(items=[], total=0)

    async def list_runs(self, **kwargs: Any) -> AdminPageView[Any]:
        self.calls.append(("runs", kwargs))
        return AdminPageView(items=[], total=0)


class _Events:
    def __init__(self) -> None:
        self.event: AgentEvent | None = None

    async def get_by_id(self, event_id: uuid.UUID, tenant_id: str) -> AgentEvent | None:
        if self.event is None or self.event.id != event_id or self.event.tenant_id != tenant_id:
            return None
        return self.event


class _Uow:
    def __init__(self) -> None:
        self.admin_queries = _AdminQueries()
        self.events = _Events()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


@pytest.fixture(autouse=True)
def _reset_factory() -> None:
    ops_tools.set_uow_factory(None)


def _ctx(tenant_id: str = "tenant-a") -> ToolInvocationContext:
    return ToolInvocationContext(tenant_id=tenant_id)


@pytest.mark.asyncio
async def test_list_events_uses_trusted_tenant_and_parses_filters() -> None:
    uow = _Uow()
    ops_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]
    session_id = uuid.uuid4()

    text = await ops_tools.ops_list_events(
        {
            "session_id": str(session_id),
            "event_type": " task_failed ",
            "since": "2h",
            "keyword": "boom",
            "limit": 999,
        },
        _ctx("tenant-a"),
    )

    assert "task_failed" in text
    kind, query = uow.admin_queries.calls[0]
    assert kind == "events"
    assert query["tenant_id"] == "tenant-a"
    assert query["session_id"] == session_id
    assert query["event_type"] == "task_failed"
    assert query["q"] == "boom"
    assert query["limit"] == MAX_LIST_LIMIT


@pytest.mark.asyncio
async def test_list_events_rejects_bad_uuid_with_hint() -> None:
    uow = _Uow()
    ops_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await ops_tools.ops_list_events({"session_id": "not-a-uuid"}, _ctx())

    assert "不是合法的 UUID" in text
    assert uow.admin_queries.calls == []


@pytest.mark.asyncio
async def test_get_event_reports_missing_without_leaking_other_tenant() -> None:
    uow = _Uow()
    ops_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]
    event_id = uuid.uuid4()

    text = await ops_tools.ops_get_event({"event_id": str(event_id)}, _ctx("tenant-a"))

    assert "事件不存在" in text
    assert "tenant-a" in text


@pytest.mark.asyncio
async def test_tools_fail_loudly_when_factory_missing() -> None:
    with pytest.raises(RuntimeError, match="set_uow_factory"):
        await ops_tools.ops_list_sessions({}, _ctx())


@pytest.mark.asyncio
async def test_failed_tasks_filters_by_since() -> None:
    uow = _Uow()
    old = AdminTaskSummary(
        id=uuid.UUID(int=1),
        session_id=uuid.UUID(int=2),
        agent_run_id=None,
        status="failed",
        input_preview=None,
        output_preview=None,
        error_message="old",
        created_at=datetime.now(UTC) - timedelta(days=3),
        updated_at=datetime.now(UTC),
        finished_at=datetime.now(UTC),
    )
    new = AdminTaskSummary(
        id=uuid.UUID(int=3),
        session_id=uuid.UUID(int=4),
        agent_run_id=None,
        status="failed",
        input_preview=None,
        output_preview=None,
        error_message="new",
        created_at=datetime.now(UTC) - timedelta(minutes=5),
        updated_at=datetime.now(UTC),
        finished_at=datetime.now(UTC),
    )

    async def _list_tasks(**_kwargs: Any) -> AdminPageView[AdminTaskSummary]:
        return AdminPageView(items=[new, old], total=2)

    uow.admin_queries.list_tasks = _list_tasks  # type: ignore[assignment]
    ops_tools.set_uow_factory(lambda: uow)  # type: ignore[arg-type,return-value]

    text = await ops_tools.ops_list_failed_tasks({"since": "1h"}, _ctx())

    assert "new" in text
    assert "old" not in text
