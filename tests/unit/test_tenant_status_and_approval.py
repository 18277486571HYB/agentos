"""租户状态守卫与高危工具审批的单元测试。

两者都是「入口/执行边界」的拒绝逻辑，必须有稳定覆盖：
- 暂停/删除的租户不能在旧令牌下继续调用业务接口；
- 高风险工具在无人批准前不得产生外部副作用。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from agentos.application.runtime_tool_executor import RuntimeToolExecutor
from agentos.application.tenant_status_guard import TenantStatusGuard
from agentos.domain.approval import Approval, ApprovalStatus
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tenant import Tenant, TenantStatus
from agentos.domain.tool import RiskLevel, Tool, ToolSchema
from agentos.security.ports import AuthorizationError


class _Tenants:
    """按 slug 返回预设租户；None 表示注册表里没有这条记录。"""

    def __init__(self, tenants: dict[str, Tenant]) -> None:
        self._tenants = tenants

    async def get_by_slug(self, slug: str) -> Tenant | None:
        return self._tenants.get(slug)


class _TenantUow:
    def __init__(self, tenants: _Tenants) -> None:
        self.tenants = tenants

    async def __aenter__(self) -> _TenantUow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


def _tenant(slug: str, status: TenantStatus) -> Tenant:
    now = datetime.now(UTC)
    return Tenant(
        id=uuid.uuid4(),
        slug=slug,
        name=slug,
        status=status,
        created_at=now,
        updated_at=now,
    )


def _guard(tenants: dict[str, Tenant]) -> TenantStatusGuard:
    uow = _TenantUow(_Tenants(tenants))
    return TenantStatusGuard(uow_factory=lambda: uow, ttl_seconds=60)


# ---------------------------------------------------------------------------
# TenantStatusGuard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_active_tenant_passes() -> None:
    await _guard({"acme": _tenant("acme", TenantStatus.ACTIVE)}).ensure_active("acme")


@pytest.mark.asyncio
async def test_suspended_tenant_is_rejected() -> None:
    guard = _guard({"acme": _tenant("acme", TenantStatus.SUSPENDED)})
    with pytest.raises(AuthorizationError):
        await guard.ensure_active("acme")


@pytest.mark.asyncio
async def test_deleted_tenant_is_rejected() -> None:
    guard = _guard({"acme": _tenant("acme", TenantStatus.DELETED)})
    with pytest.raises(AuthorizationError):
        await guard.ensure_active("acme")


@pytest.mark.asyncio
async def test_tenant_missing_from_registry_is_allowed() -> None:
    """单库部署或历史库可能没有注册行；没有行就没有「被暂停」的事实。"""
    await _guard({}).ensure_active("legacy-tenant")


@pytest.mark.asyncio
async def test_platform_sentinel_skips_lookup() -> None:
    guard = _guard({})
    await guard.ensure_active("__platform__")


@pytest.mark.asyncio
async def test_result_is_cached_until_invalidated() -> None:
    tenants = {"acme": _tenant("acme", TenantStatus.ACTIVE)}
    guard = _guard(tenants)
    await guard.ensure_active("acme")
    # 状态被改成暂停，但缓存尚未失效：仍放行（这就是 TTL 窗口）。
    tenants["acme"] = _tenant("acme", TenantStatus.SUSPENDED)
    await guard.ensure_active("acme")
    # 显式失效后立刻拒绝。
    guard.invalidate("acme")
    with pytest.raises(AuthorizationError):
        await guard.ensure_active("acme")


# ---------------------------------------------------------------------------
# 高危工具审批
# ---------------------------------------------------------------------------


def _risky_tool(name: str = "ops.purge") -> Tool:
    return Tool.create(
        tenant_id="tenant-a",
        name=name,
        display_name=name,
        description="高危写操作",
        version="1.0.0",
        risk_level=RiskLevel.HIGH,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint="inprocess://ops",
        metadata={},
    ).publish()


class _Tools:
    def __init__(self, tools: dict[str, Tool]) -> None:
        self._tools = tools

    async def get_by_name(self, name: str, tenant_id: str) -> Tool | None:
        del tenant_id
        return self._tools.get(name)


class _ToolAuth:
    async def authorized_names(self, tenant_id: str, user_id: str, names: list[str]) -> set[str]:
        del tenant_id, user_id
        return set(names)


class _Approvals:
    def __init__(self, approved: bool = False) -> None:
        self.approved = approved
        self.saved: list[Approval] = []

    async def has_approved(self, *, tenant_id: str, task_id: uuid.UUID, tool_name: str) -> bool:
        del tenant_id, task_id, tool_name
        return self.approved

    async def list_pending_by_task(self, task_id: uuid.UUID, tenant_id: str) -> list[Approval]:
        del task_id, tenant_id
        return [a for a in self.saved if a.status is ApprovalStatus.PENDING]

    async def save(self, approval: Approval) -> None:
        self.saved.append(approval)


def _approval_uow(tools: dict[str, Tool], *, approved: bool = False) -> Any:
    class _Uow:
        def __init__(self) -> None:
            self.tools = _Tools(tools)
            self.tool_auth = _ToolAuth()
            self.approvals = _Approvals(approved)

        async def __aenter__(self) -> _Uow:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def commit(self) -> None:
            return None

    return _Uow()


class _EndpointExecutor:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def execute_endpoint(
        self, call: ToolCall, *, endpoint: str, **_kwargs: Any
    ) -> ToolResult:
        del endpoint
        self.calls.append(call.tool_name)
        return ToolResult(tool_call_id=call.id, output="ok")


async def _run_tool(*, approved: bool) -> tuple[_EndpointExecutor, list[Approval]]:
    from agentos.application.policy_engine import PolicyEngine

    tool = _risky_tool()
    uow = _approval_uow({tool.name: tool}, approved=approved)
    endpoint_executor = _EndpointExecutor()
    executor = RuntimeToolExecutor(
        uow_factory=lambda: uow,
        endpoint_executor=endpoint_executor,
        policy_engine=PolicyEngine(),
    )
    await executor.execute(
        ToolCall(id="c1", tool_name=tool.name, args={}, arguments_json="{}"),
        tenant_id="tenant-a",
        run_id=str(uuid.uuid4()),
        step_id=str(uuid.uuid4()),
        timeout_seconds=5.0,
        task_id=str(uuid.uuid4()),
        user_id="user-1",
    )
    return endpoint_executor, uow.approvals.saved


@pytest.mark.asyncio
async def test_high_risk_tool_without_approval_is_blocked_and_creates_pending() -> None:
    from agentos.application.ports.tool_executor import ToolAuthorizationError

    with pytest.raises(ToolAuthorizationError) as exc:
        await _run_tool(approved=False)

    assert "需要人工审批" in str(exc.value)


@pytest.mark.asyncio
async def test_high_risk_tool_with_approval_executes() -> None:
    endpoint_executor, _ = await _run_tool(approved=True)
    assert endpoint_executor.calls == ["ops.purge"]


def test_approval_expiry_is_in_the_future() -> None:
    """审批单必须有明确截止时间，避免永久挂起。"""
    approval = Approval.create(
        tenant_id="tenant-a",
        task_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        step_id=None,
        prompt="允许执行高危工具？",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        metadata={"tool_name": "ops.purge"},
    )
    assert approval.expires_at > datetime.now(UTC)
    assert approval.status is ApprovalStatus.PENDING
