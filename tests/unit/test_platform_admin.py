"""平台管理域单元测试：平台管理员判定、租户头覆盖、管理查询与监控摘要。

覆盖 0.11.0 新增的平台管理能力：
1. require_platform_principal 的判定与 X-AgentOS-Tenant 覆盖语义
   （非平台管理员带头 403；管理员带头切换租户绑定；带头缺头 400）。
2. PostgresAdminQueryRepository 的行映射与空页 total=0。
3. metrics-summary 的投影行累加（含多租户库求和场景与未知指标忽略）。
4. TenantManager.list_tenants 与 TenantRepository.list_all 不泄露 dsn。
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from agentos.domain.admin_view import AdminPageView
from agentos.domain.tenant import Tenant, TenantStatus
from agentos.interface.platform_auth import (
    PLATFORM_MANAGE_SCOPE,
    PLATFORM_TENANT_ID,
    TENANT_HEADER,
    InvalidTenantHeaderError,
    is_platform_admin,
)
from agentos.interface.routes.admin import _accumulate, _empty_summary
from agentos.security.ports import Principal

# ---------------------------------------------------------------------------
# 平台管理员判定
# ---------------------------------------------------------------------------


def _principal(
    tenant_id: str = "tenant-a",
    scopes: frozenset[str] = frozenset(),
) -> Principal:
    return Principal(tenant_id=tenant_id, user_id="u1", scopes=scopes)


def test_scope_grants_platform_admin() -> None:
    """scopes 含 agentos.platform.manage 即平台管理员。"""
    assert is_platform_admin(_principal(scopes=frozenset({PLATFORM_MANAGE_SCOPE})))


def test_platform_sentinel_tenant_is_admin() -> None:
    """未携带 scope 时，平台哨兵租户身份兜底视为平台管理员。"""
    assert is_platform_admin(_principal(tenant_id=PLATFORM_TENANT_ID))


def test_ordinary_tenant_is_not_admin() -> None:
    """普通租户且无管理 scope：非平台管理员。"""
    assert not is_platform_admin(_principal())


# ---------------------------------------------------------------------------
# require_platform_principal / require_platform_tenant 行为
# ---------------------------------------------------------------------------


class _FakeVerifier:
    """按预设返回 Principal 的 TokenVerifier 替身。"""

    def __init__(self, principal: Principal) -> None:
        self._principal = principal

    async def verify(self, token: str) -> Principal:
        return self._principal


class _FakeState:
    def __init__(self, verifier: _FakeVerifier) -> None:
        from types import SimpleNamespace

        self.container = SimpleNamespace(token_verifier=verifier)


class _FakeApp:
    def __init__(self, verifier: _FakeVerifier) -> None:
        self.state = _FakeState(verifier)


class _FakeRequest:
    """最小化 Request 替身：只提供 headers 与 app.state。"""

    def __init__(self, app: _FakeApp, headers: dict[str, str]) -> None:
        self.app = app
        self.headers = headers
        from types import SimpleNamespace

        self.state = SimpleNamespace()


from agentos.interface import platform_auth  # noqa: E402


def _request(principal: Principal, headers: dict[str, str]) -> _FakeRequest:
    merged = {"Authorization": "Bearer test-token", **headers}
    return _FakeRequest(_FakeApp(_FakeVerifier(principal)), merged)


@pytest.mark.asyncio
async def test_non_admin_with_tenant_header_gets_forbidden() -> None:
    """普通租户携带 X-AgentOS-Tenant 头：403，不切换租户绑定。"""
    from agentos.infrastructure.postgres.tenant_context import bind_tenant
    from agentos.security.ports import AuthorizationError

    bind_tenant("tenant-a")
    req = _request(_principal(), {TENANT_HEADER: "victim-tenant"})
    with pytest.raises(AuthorizationError):
        await platform_auth.require_platform_principal(req)


@pytest.mark.asyncio
async def test_admin_with_header_binds_header_tenant() -> None:
    """平台管理员带头：租户绑定切换为头值。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id

    req = _request(
        _principal(tenant_id=PLATFORM_TENANT_ID),
        {TENANT_HEADER: "acme-corp"},
    )
    principal = await platform_auth.require_platform_principal(req)
    assert principal.tenant_id == PLATFORM_TENANT_ID
    assert current_tenant_id() == "acme-corp"


@pytest.mark.asyncio
async def test_admin_without_header_binds_own_tenant() -> None:
    """平台管理员不带头：保持平台哨兵绑定（控制面端点语义）。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id

    req = _request(_principal(tenant_id=PLATFORM_TENANT_ID), {})
    await platform_auth.require_platform_principal(req)
    assert current_tenant_id() == PLATFORM_TENANT_ID


@pytest.mark.asyncio
async def test_scope_admin_without_header_binds_token_tenant() -> None:
    """带管理 scope 的业务租户令牌：不带头时绑定自身租户。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id

    req = _request(
        _principal(tenant_id="chatmov-primary", scopes=frozenset({PLATFORM_MANAGE_SCOPE})),
        {},
    )
    await platform_auth.require_platform_principal(req)
    assert current_tenant_id() == "chatmov-primary"


@pytest.mark.asyncio
async def test_admin_blank_header_raises_invalid() -> None:
    """平台管理员携带空白 X-AgentOS-Tenant：400（InvalidTenantHeaderError）。"""
    req = _request(_principal(tenant_id=PLATFORM_TENANT_ID), {TENANT_HEADER: "   "})
    with pytest.raises(InvalidTenantHeaderError):
        await platform_auth.require_platform_principal(req)


@pytest.mark.asyncio
async def test_require_platform_tenant_requires_header() -> None:
    """需要租户作用域的端点缺头：InvalidTenantHeaderError（400）。"""
    req = _request(_principal(tenant_id=PLATFORM_TENANT_ID), {})
    with pytest.raises(InvalidTenantHeaderError):
        await platform_auth.require_platform_tenant(req)


@pytest.mark.asyncio
async def test_require_platform_tenant_returns_header_value() -> None:
    req = _request(_principal(tenant_id=PLATFORM_TENANT_ID), {TENANT_HEADER: "acme-corp"})
    assert await platform_auth.require_platform_tenant(req) == "acme-corp"


# ---------------------------------------------------------------------------
# AdminQueryRepository 行映射
# ---------------------------------------------------------------------------


class _FakeConn:
    """按 (sql 首行注释关键词, 参数) 返回预设行的连接替身。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, args))
        return self._rows


def test_admin_repo_maps_session_rows_and_total() -> None:
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    now = datetime.now(UTC)
    conn = _FakeConn(
        [
            {
                "id": uuid.uuid4(),
                "user_id": "u1",
                "title": "会话",
                "status": "idle",
                "created_at": now,
                "updated_at": now,
                "total_count": 7,
            }
        ]
    )
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_sessions(tenant_id="acme", status="idle", limit=50, offset=0))
    assert isinstance(page, AdminPageView)
    assert page.total == 7
    assert page.items[0].title == "会话"
    # 参数顺序：tenant_id, status, limit, offset
    assert conn.calls[0][1] == ("acme", "idle", 50, 0)


def test_admin_repo_empty_page_total_is_zero() -> None:
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    conn = _FakeConn([])
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_tasks(tenant_id="acme"))
    assert page.items == []
    assert page.total == 0


def test_admin_repo_maps_event_rows() -> None:
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    now = datetime.now(UTC)
    task_id = uuid.uuid4()
    conn = _FakeConn(
        [
            {
                "id": uuid.uuid4(),
                "session_id": uuid.uuid4(),
                "task_id": task_id,
                "sequence": 3,
                "event_type": "task_completed",
                "occurred_at": now,
                "payload_preview": '{"x": 1}',
                "payload_size": 8,
                "task_status": "completed",
                "task_error": None,
                "total_count": 1,
            }
        ]
    )
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_events(tenant_id="acme", q="x", limit=100, offset=0))
    assert page.items[0].payload_preview == '{"x": 1}'
    assert page.items[0].payload_size == 8
    assert page.items[0].sequence == 3
    # 每条日志都能回答「属于哪个请求、该请求最后成功了吗」。
    assert page.items[0].task_id == task_id
    assert page.items[0].task_status == "completed"
    args = conn.calls[0][1]
    # 参数顺序：tenant_id, session_id, event_type, since, until, q, limit, offset
    assert args[0] == "acme" and args[5] == "x" and args[6] == 100


def test_admin_repo_maps_tool_detail_for_model_and_tool_events() -> None:
    """model_response 带调用参数，tool_result 带返回内容——两者都要能直接展示。"""
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    now = datetime.now(UTC)
    conn = _FakeConn(
        [
            {
                "id": uuid.uuid4(),
                "session_id": uuid.uuid4(),
                "task_id": uuid.uuid4(),
                "sequence": 24,
                "event_type": "model_response",
                "occurred_at": now,
                "payload_preview": "{}",
                "payload_size": 2,
                "task_status": "completed",
                "tool_calls": (
                    '[{"id": "call-1", "name": "system.current_time",'
                    ' "arguments": "{\\"timezone\\":\\"UTC\\"}"}]'
                ),
                "total_count": 2,
            },
            {
                "id": uuid.uuid4(),
                "session_id": uuid.uuid4(),
                "task_id": uuid.uuid4(),
                "sequence": 22,
                "event_type": "tool_result",
                "occurred_at": now,
                "payload_preview": "{}",
                "payload_size": 2,
                "task_status": "completed",
                "usage_tool_name": "system.current_time",
                "tool_call_id": "call-1",
                "tool_call_index": 0,
                "tool_output": '{"iso8601": "2026-11-01T04:56:35+00:00"}',
                "tool_status": "success",
                "total_count": 2,
            },
        ]
    )
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_events(tenant_id="acme"))

    model_tool = page.items[0].tool
    assert model_tool is not None
    assert [call.name for call in model_tool.calls] == ["system.current_time"]
    assert model_tool.calls[0].arguments == '{"timezone":"UTC"}'

    result_tool = page.items[1].tool
    assert result_tool is not None
    assert result_tool.name == "system.current_time"
    assert result_tool.call_id == "call-1"
    assert result_tool.call_index == 0
    assert result_tool.output is not None and "iso8601" in result_tool.output
    assert result_tool.status == "success"


def test_admin_repo_maps_tool_call_ordinal() -> None:
    """同一工具被重复调用时，列表要能标出「本次请求第几次」。"""
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    now = datetime.now(UTC)
    task_id = uuid.uuid4()
    base = {
        "session_id": uuid.uuid4(),
        "task_id": task_id,
        "event_type": "tool_result",
        "occurred_at": now,
        "payload_preview": "{}",
        "payload_size": 2,
        "task_status": "completed",
        "usage_tool_name": "system.current_time",
        "tool_status": "success",
        "total_count": 2,
    }
    conn = _FakeConn(
        [
            {**base, "id": uuid.uuid4(), "sequence": 20, "tool_call_ordinal": 2},
            {**base, "id": uuid.uuid4(), "sequence": 10, "tool_call_ordinal": 1},
        ]
    )
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_events(tenant_id="acme"))

    assert page.items[0].tool is not None
    assert page.items[0].tool.call_ordinal == 2
    assert page.items[1].tool is not None
    assert page.items[1].tool.call_ordinal == 1


def test_event_detail_tool_matches_list_semantics() -> None:
    """详情端点按列表同一口径从 payload 组装工具细节。"""
    from agentos.interface.routes.admin import _tool_from_payload

    model_detail = _tool_from_payload(
        {
            "tool_calls": [
                {
                    "id": "call-1",
                    "name": "system.current_time",
                    "arguments_json": '{"timezone":"UTC"}',
                }
            ]
        },
        "model_response",
    )
    assert model_detail is not None
    assert model_detail.calls[0].name == "system.current_time"
    assert model_detail.status is None  # 模型事件没有工具执行状态

    result_detail = _tool_from_payload(
        {"tool_name": "system.current_time", "output": "ok", "tool_call_id": "call-1"},
        "tool_result",
    )
    assert result_detail is not None
    assert result_detail.output == "ok"
    assert result_detail.status == "success"

    assert _tool_from_payload({"content": "hi"}, "user_message") is None


def test_admin_repo_maps_event_usage_facts() -> None:
    """列表 SQL 提取的计量列要落到 usage；没有计量的事件保持 None。"""
    from agentos.infrastructure.postgres.admin_query_repository import (
        PostgresAdminQueryRepository,
    )

    now = datetime.now(UTC)
    conn = _FakeConn(
        [
            {
                "id": uuid.uuid4(),
                "session_id": uuid.uuid4(),
                "sequence": 5,
                "event_type": "usage_recorded",
                "occurred_at": now,
                "payload_preview": "{}",
                "payload_size": 2,
                "total_count": 2,
                "usage_input_tokens": 11,
                "usage_output_tokens": 4,
                "usage_total_tokens": 15,
                "usage_cost_micro_usd": 818,
                "usage_cost_status": "final",
                "usage_model_id": "codex/deepseek-flash",
                "usage_tool_name": None,
                "usage_tool_status": None,
                "usage_operation_id": None,
                "usage_request_id": "req-1",
            },
            {
                "id": uuid.uuid4(),
                "session_id": uuid.uuid4(),
                "sequence": 4,
                "event_type": "user_message",
                "occurred_at": now,
                "payload_preview": "{}",
                "payload_size": 2,
                "total_count": 2,
            },
        ]
    )
    repo = PostgresAdminQueryRepository(conn)  # type: ignore[arg-type]
    page = asyncio.run(repo.list_events(tenant_id="acme"))

    usage = page.items[0].usage
    assert usage is not None
    assert usage.cost_micro_usd == 818
    assert usage.cost_status == "final"
    assert (usage.input_tokens, usage.output_tokens, usage.total_tokens) == (11, 4, 15)
    assert usage.model_id == "codex/deepseek-flash"
    assert usage.request_id == "req-1"
    # 普通事件没有任何计量字段 → None，而不是伪造一个全零结构。
    assert page.items[1].usage is None


def test_event_detail_usage_only_takes_error_for_tool_events() -> None:
    """任务失败事件的 error 是失败原因，不能当成工具执行状态展示。"""
    from agentos.interface.routes.admin import _usage_from_payload

    task_failed = _usage_from_payload({"error": "达到最大步骤数"}, "task_failed")
    assert task_failed is None

    tool_error = _usage_from_payload(
        {"tool_name": "document.read", "error": "tool_timeout", "operation_id": "op-1"},
        "tool_error",
    )
    assert tool_error is not None
    assert tool_error.tool_status == "tool_timeout"
    assert tool_error.tool_name == "document.read"


# ---------------------------------------------------------------------------
# metrics-summary 累加
# ---------------------------------------------------------------------------


def test_metrics_summary_accumulates_across_pools() -> None:
    """多库聚合后的投影行（同名指标多行）累加为单一摘要。"""
    summary = _empty_summary()
    rows = [
        {"metric": "tasks_by_status", "label": "completed", "value": 42.0},
        {"metric": "tasks_by_status", "label": "completed", "value": 8.0},
        {"metric": "tasks_by_status", "label": "failed", "value": 10.0},
        {"metric": "outbox_pending", "label": "", "value": 3.0},
        {"metric": "outbox_failed", "label": "", "value": 1.0},
        {"metric": "cost_pending_reconciliation", "label": "", "value": 0.0},
        {"metric": "cost_unresolved_total", "label": "", "value": 2.0},
        {"metric": "tokens_24h", "label": "input", "value": 123.0},
        {"metric": "tokens_24h", "label": "output", "value": 456.0},
        {"metric": "cost_micro_usd_24h", "label": "", "value": 789.0},
    ]
    for row in rows:
        _accumulate(summary, str(row["metric"]), str(row["label"]), int(row["value"]))
    assert summary.tasks_by_status == {"completed": 50, "failed": 10}
    assert summary.outbox_pending == 3
    assert summary.outbox_failed == 1
    assert summary.cost_unresolved_total == 2
    assert summary.tokens_24h == {"input": 123, "output": 456}
    assert summary.cost_micro_usd_24h == 789


def test_metrics_summary_ignores_unknown_metric() -> None:
    """新增指标名未知时忽略，不破坏摘要结构（向前兼容）。"""
    summary = _empty_summary()
    _accumulate(summary, "some_future_metric", "", 5)
    assert summary.outbox_pending == 0


# ---------------------------------------------------------------------------
# TenantManager.list_tenants / TenantRepository.list_all
# ---------------------------------------------------------------------------


class _FakeTenantRepo:
    """list_all 返回不含 dsn 的租户集合。"""

    async def get_by_id(self, tenant_id: str) -> Tenant | None:
        return None

    async def get_by_slug(self, slug: str) -> Tenant | None:
        return None

    async def save(self, tenant: Tenant) -> None:
        return None

    async def list_all(self) -> list[Tenant]:
        return [
            Tenant.create(slug="acme", name="ACME"),
            Tenant.create(slug="beta", name="Beta"),
        ]


class _FakeUow:
    """把 tenants 仓库暴露为 fake 的 UoW。"""

    def __init__(self) -> None:
        self.tenants = _FakeTenantRepo()

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


def test_tenant_manager_list_tenants() -> None:
    from agentos.application.tenant_manager import TenantManager

    manager = TenantManager(uow_factory=lambda: _FakeUow())  # type: ignore[arg-type]
    tenants = asyncio.run(manager.list_tenants())
    assert [t.slug for t in tenants] == ["acme", "beta"]
    # 列表视图绝不携带 dsn
    assert all(t.dsn is None for t in tenants)


def test_tenant_row_mapping_drops_dsn() -> None:
    """list_all 的行映射即使 SQL 意外返回 dsn 列也置 None（防御）。"""
    from agentos.infrastructure.postgres.tenant_repository import (
        _row_to_tenant_without_dsn,
    )

    now = datetime.now(UTC)
    row = {
        "id": uuid.uuid4(),
        "slug": "acme",
        "name": "ACME",
        "status": TenantStatus.ACTIVE.value,
        "created_at": now,
        "updated_at": now,
    }
    tenant = _row_to_tenant_without_dsn(row)  # type: ignore[arg-type]
    assert tenant.dsn is None
    assert tenant.slug == "acme"


# ---------------------------------------------------------------------------
# 插件管理路由认证（routes/plugins.py）
# ---------------------------------------------------------------------------


def _plugin_request(principal: Principal, headers: dict[str, str]) -> _FakeRequest:
    return _request(principal, headers)


@pytest.mark.asyncio
async def test_plugin_routes_reject_missing_token() -> None:
    """无 Authorization 头：认证失败，不再静默放行为平台级操作。"""
    from agentos.interface.routes import plugins as plugins_route
    from agentos.security.ports import AuthenticationError

    req = _FakeRequest(_FakeApp(_FakeVerifier(_principal())), {})
    with pytest.raises(AuthenticationError):
        await plugins_route.get_platform_principal(req)


@pytest.mark.asyncio
async def test_plugin_routes_reject_ordinary_tenant() -> None:
    """普通租户令牌：403，不能装/卸平台插件。"""
    from agentos.interface.routes import plugins as plugins_route

    req = _plugin_request(_principal(tenant_id="tenant-a"), {})
    with pytest.raises(platform_auth.AuthorizationError):
        await plugins_route.get_platform_principal(req)


@pytest.mark.asyncio
async def test_plugin_admin_without_header_binds_platform() -> None:
    """平台管理员不带头：绑定平台哨兵租户（插件默认平台级安装包）。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id
    from agentos.interface.routes import plugins as plugins_route

    req = _plugin_request(_principal(tenant_id=PLATFORM_TENANT_ID), {})
    await plugins_route.get_platform_principal(req)
    assert current_tenant_id() == PLATFORM_TENANT_ID
    assert plugins_route._tenant_id(req) == PLATFORM_TENANT_ID


@pytest.mark.asyncio
async def test_plugin_admin_with_header_binds_and_targets_tenant() -> None:
    """平台管理员带头：绑定与写入归属都切到头指定租户，保持一致。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id
    from agentos.interface.routes import plugins as plugins_route

    req = _plugin_request(_principal(tenant_id=PLATFORM_TENANT_ID), {TENANT_HEADER: "acme-corp"})
    await plugins_route.get_platform_principal(req)
    assert current_tenant_id() == "acme-corp"
    assert plugins_route._tenant_id(req) == "acme-corp"


@pytest.mark.asyncio
async def test_plugin_scope_admin_without_header_binds_platform() -> None:
    """持 agentos.platform.manage 的业务令牌不带头：仍落平台级，而非其自身租户。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id
    from agentos.interface.routes import plugins as plugins_route

    req = _plugin_request(
        _principal(tenant_id="chatmov-primary", scopes=frozenset({PLATFORM_MANAGE_SCOPE})),
        {},
    )
    await plugins_route.get_platform_principal(req)
    assert current_tenant_id() == PLATFORM_TENANT_ID
