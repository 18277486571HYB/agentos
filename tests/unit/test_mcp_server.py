"""MCP 可观测性端点单元测试：认证边界、工具清单与租户作用域。

用真实 MCP 客户端（Streamable HTTP / ASGI 传输）走完整握手与工具调用，
验证的不是「注册了路由」，而是外部客户端真的能拿到工具并执行查询。

租户隔离是重点：租户只来自 ``X-AgentOS-Tenant`` 头，工具参数里即使塞
tenant_id 也不会被使用（参数 schema 里根本没有这个字段）。
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any, cast

import httpx
import pytest

from agentos.domain.admin_view import AdminEventSummary, AdminPageView, AdminTaskSummary
from agentos.domain.ports import UnitOfWork
from agentos.domain.usage import UsageModelSummary, UsageSummary
from agentos.interface.mcp_server import MCP_PATH, build_asgi_app
from agentos.interface.platform_auth import OBSERVABILITY_READ_SCOPE
from agentos.security.ports import AuthenticationError, Principal


class _AdminQueries:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def list_events(self, **kwargs: Any) -> AdminPageView[AdminEventSummary]:
        self.calls.append(("events", kwargs))
        return AdminPageView(
            items=[
                AdminEventSummary(
                    id=uuid.UUID(int=1),
                    session_id=uuid.UUID(int=2),
                    sequence=1,
                    event_type="task_failed",
                    occurred_at=datetime(2026, 10, 19, 10, 0, tzinfo=UTC),
                    payload_preview='{"error":"boom"}',
                )
            ],
            total=1,
        )

    async def list_tasks(self, **kwargs: Any) -> AdminPageView[AdminTaskSummary]:
        self.calls.append(("tasks", kwargs))
        return AdminPageView(items=[], total=0)

    async def list_sessions(self, **kwargs: Any) -> AdminPageView[Any]:
        self.calls.append(("sessions", kwargs))
        return AdminPageView(items=[], total=0)

    async def list_runs(self, **kwargs: Any) -> AdminPageView[Any]:
        self.calls.append(("runs", kwargs))
        return AdminPageView(items=[], total=0)


class _Events:
    async def get_by_id(self, event_id: uuid.UUID, tenant_id: str) -> None:
        return None


class _Usage:
    def __init__(self) -> None:
        self.calls: list[tuple[str, datetime, int]] = []

    async def summarize_usage(
        self, tenant_id: str, *, since: datetime, model_limit: int = 10
    ) -> UsageSummary:
        self.calls.append((tenant_id, since, model_limit))
        return UsageSummary(
            tenant_id=tenant_id,
            since=since,
            input_tokens=1200,
            output_tokens=340,
            tool_calls=7,
            cost_micro_usd=5200,
            cost_records=3,
            unresolved_cost_records=1,
            record_count=11,
            model_count=1,
            models=(
                UsageModelSummary(
                    model_id="gpt-5.6-sol",
                    input_tokens=1200,
                    output_tokens=340,
                    cost_micro_usd=5200,
                    unresolved_cost_records=1,
                ),
            ),
        )


class _Uow:
    def __init__(self) -> None:
        self.admin_queries = _AdminQueries()
        self.events = _Events()
        self.usage = _Usage()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


_UOW = _Uow()


def _tenant_from_token(token: str) -> Principal:
    if token == "platform-token":
        return Principal(tenant_id="__platform__", user_id="admin")
    if token == "tenant-token":
        return Principal(tenant_id="tenant-a", user_id="u1")
    if token == "tenant-observability-token":
        return Principal(
            tenant_id="tenant-a",
            user_id="machine",
            scopes=frozenset({OBSERVABILITY_READ_SCOPE}),
            app_id="app-a",
            is_machine=True,
        )
    raise AuthenticationError("invalid token")


async def _verifier(token: str) -> Principal:
    return _tenant_from_token(token)


def _app() -> Any:
    return build_asgi_app(
        uow_factory=cast(Callable[[], UnitOfWork], lambda: _UOW),
        token_verifier=_verifier,
    )


def _headers(**extra: str) -> dict[str, str]:
    base = {"Authorization": "Bearer platform-token", "X-AgentOS-Tenant": "tenant-a"}
    base.update(extra)
    return base


async def _request(
    app: Any, *, headers: dict[str, str] | None = None, method: str = "POST"
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.request(
            method,
            MCP_PATH,
            headers=headers or {},
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        )


@pytest.mark.asyncio
async def test_missing_bearer_is_401() -> None:
    app = _app()
    async with app.session_manager.run():
        response = await _request(app, headers={"X-AgentOS-Tenant": "tenant-a"})
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHENTICATED"


@pytest.mark.asyncio
async def test_non_platform_admin_is_403() -> None:
    app = _app()
    async with app.session_manager.run():
        response = await _request(
            app, headers={"Authorization": "Bearer tenant-token", "X-AgentOS-Tenant": "tenant-a"}
        )
    assert response.status_code == 403
    assert response.json()["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_missing_tenant_header_is_400() -> None:
    app = _app()
    async with app.session_manager.run():
        response = await _request(app, headers={"Authorization": "Bearer platform-token"})
    assert response.status_code == 400
    assert "X-AgentOS-Tenant" in response.json()["message"]


@pytest.mark.asyncio
async def test_invalid_token_is_401() -> None:
    app = _app()
    async with app.session_manager.run():
        response = await _request(
            app, headers={"Authorization": "Bearer nope", "X-AgentOS-Tenant": "tenant-a"}
        )
    assert response.status_code == 401


def _mcp_client(transport: httpx.ASGITransport, headers: dict[str, str]) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=transport,
        headers=headers,
        timeout=httpx.Timeout(30.0, read=30.0),
    )


async def _session(app: Any, *, headers: dict[str, str]) -> AsyncIterator[Any]:
    """进入一次真实 MCP 会话；session_manager 必须在同一任务组内运行。"""
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    client = _mcp_client(httpx.ASGITransport(app=app), headers)
    async with client:
        async with streamable_http_client(f"http://test{MCP_PATH}", http_client=client) as (
            read_stream,
            write_stream,
            _,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                yield session


@pytest.mark.asyncio
async def test_lists_all_ops_tools() -> None:
    app = _app()
    async with app.session_manager.run():
        async for session in _session(app, headers=_headers()):
            tools = await session.list_tools()
    names = {tool.name for tool in tools.tools}
    assert names == {
        "ops.list_events",
        "ops.get_event",
        "ops.list_tasks",
        "ops.list_failed_tasks",
        "ops.list_sessions",
        "ops.list_runs",
        "ops.get_usage_summary",
    }
    assert all(tool.description for tool in tools.tools)


@pytest.mark.asyncio
async def test_call_tool_uses_header_tenant_and_returns_text() -> None:
    _UOW.admin_queries.calls.clear()
    app = _app()
    async with app.session_manager.run():
        async for session in _session(app, headers=_headers()):
            result = await session.call_tool("ops.list_events", {"limit": 999})

    assert result.isError is False
    text = result.content[0].text
    assert "task_failed" in text
    kind, query = _UOW.admin_queries.calls[0]
    assert kind == "events"
    # 租户只来自请求头；调用参数里没有可伪造租户的入口。
    assert query["tenant_id"] == "tenant-a"
    assert query["limit"] == 50


@pytest.mark.asyncio
async def test_unknown_tool_is_reported_without_querying() -> None:
    _UOW.admin_queries.calls.clear()
    app = _app()
    async with app.session_manager.run():
        async for session in _session(app, headers=_headers()):
            try:
                result = await session.call_tool("ops.drop_database", {})
            except Exception:
                # 客户端可能因服务端返回 JSON-RPC 错误而抛异常；两种都可接受，
                # 关键是不能触达数据库。
                result = None

    assert _UOW.admin_queries.calls == []
    if result is not None:
        assert "未知工具" in result.content[0].text


@pytest.mark.asyncio
async def test_get_event_reports_missing_event() -> None:
    app = _app()
    event_id = str(uuid.uuid4())
    async with app.session_manager.run():
        async for session in _session(app, headers=_headers()):
            result = await session.call_tool("ops.get_event", {"event_id": event_id})

    assert result.isError is False
    assert "事件不存在" in result.content[0].text


@pytest.mark.asyncio
async def test_tenant_self_service_token_reads_own_tenant() -> None:
    """租户机器令牌持 observability.read：无需租户头，数据范围固定为本租户。"""
    _UOW.admin_queries.calls.clear()
    app = _app()
    headers = {"Authorization": "Bearer tenant-observability-token"}
    async with app.session_manager.run():
        async for session in _session(app, headers=headers):
            result = await session.call_tool("ops.list_events", {"limit": 5})

    assert result.isError is False
    kind, query = _UOW.admin_queries.calls[0]
    assert kind == "events"
    assert query["tenant_id"] == "tenant-a"


@pytest.mark.asyncio
async def test_tenant_self_service_token_rejects_tenant_header() -> None:
    """租户自助模式带 X-AgentOS-Tenant 一律 403，防止借头改作用域。"""
    app = _app()
    async with app.session_manager.run():
        response = await _request(
            app,
            headers={
                "Authorization": "Bearer tenant-observability-token",
                "X-AgentOS-Tenant": "tenant-b",
            },
        )
    assert response.status_code == 403
    assert response.json()["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_usage_summary_tool_returns_totals_and_models() -> None:
    _UOW.usage.calls.clear()
    app = _app()
    async with app.session_manager.run():
        async for session in _session(app, headers=_headers()):
            result = await session.call_tool("ops.get_usage_summary", {"model_limit": 99})

    assert result.isError is False
    text = result.content[0].text
    assert "合计 token: 1540" in text
    assert "gpt-5.6-sol" in text
    assert "尚未取到权威费用" in text
    tenant_id, since, model_limit = _UOW.usage.calls[0]
    assert tenant_id == "tenant-a"
    assert model_limit == 20
    assert since.tzinfo is not None
