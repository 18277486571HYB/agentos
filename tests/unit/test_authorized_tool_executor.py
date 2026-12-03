"""AuthorizedToolExecutor 单元测试：注册表解析、required_scopes 与 endpoint 分派。

这里覆盖的是「模型发起工具调用之后、真正执行之前」的那段链路：
- 工具不在租户可视范围内 → ToolNotFoundError（不落到执行器）。
- 插件声明了 required_scopes 而当前凭据不具备 → ToolAuthorizationError。
- 凭据具备 / 未提供凭据集合（内部调用）→ 交给 endpoint 执行器。
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.authorized_tool_executor import AuthorizedToolExecutor
from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
)
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tool import RiskLevel, Tool, ToolSchema


def _tool(*, name: str, endpoint: str, required_scopes: list[str] | None = None) -> Tool:
    metadata: dict[str, Any] = {}
    if required_scopes is not None:
        metadata["required_scopes"] = required_scopes
    return Tool.create(
        tenant_id="tenant-a",
        name=name,
        display_name=name,
        description="测试工具",
        version="1.0.0",
        risk_level=RiskLevel.LOW,
        schema=ToolSchema(input_schema={}, output_schema={}),
        runtime_endpoint=endpoint,
        metadata=metadata,
    ).publish()


class _Tools:
    def __init__(self, tools: dict[str, Tool]) -> None:
        self._tools = tools

    async def get_by_name(self, name: str, tenant_id: str) -> Tool | None:
        del tenant_id
        return self._tools.get(name)


class _Uow:
    def __init__(self, tools: _Tools) -> None:
        self.tools = tools

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


class _EndpointExecutor:
    def __init__(self) -> None:
        self.calls: list[tuple[ToolCall, str]] = []

    async def execute_endpoint(
        self,
        call: ToolCall,
        *,
        endpoint: str,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
        session_id: str | None = None,
        task_id: str | None = None,
        attachments: list[Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ToolResult:
        del tenant_id, run_id, step_id, timeout_seconds, session_id, task_id
        del attachments, metadata
        self.calls.append((call, endpoint))
        return ToolResult(tool_call_id=call.id, output=f"ok:{call.tool_name}")


def _executor(tools: dict[str, Tool]) -> tuple[AuthorizedToolExecutor, _EndpointExecutor]:
    endpoint_executor = _EndpointExecutor()
    uow = _Uow(_Tools(tools))
    executor = AuthorizedToolExecutor(uow_factory=lambda: uow, endpoint_executor=endpoint_executor)
    return executor, endpoint_executor


def _call(name: str) -> ToolCall:
    return ToolCall(id=f"call-{name}", tool_name=name, args={}, arguments_json="{}")


async def _execute(
    executor: AuthorizedToolExecutor,
    name: str,
    *,
    principal_scopes: frozenset[str] | None = None,
) -> ToolResult:
    return await executor.execute(
        _call(name),
        tenant_id="tenant-a",
        run_id=str(uuid.uuid4()),
        step_id=str(uuid.uuid4()),
        timeout_seconds=5.0,
        principal_scopes=principal_scopes,
    )


@pytest.mark.asyncio
async def test_routes_to_registered_runtime_endpoint() -> None:
    executor, endpoint_executor = _executor(
        {"demo.echo": _tool(name="demo.echo", endpoint="inprocess://demo")}
    )

    result = await _execute(executor, "demo.echo")

    assert result.output == "ok:demo.echo"
    assert [endpoint for _, endpoint in endpoint_executor.calls] == ["inprocess://demo"]


@pytest.mark.asyncio
async def test_unknown_tool_is_rejected_before_dispatch() -> None:
    executor, endpoint_executor = _executor({})

    with pytest.raises(ToolNotFoundError):
        await _execute(executor, "demo.missing")

    assert endpoint_executor.calls == []


@pytest.mark.asyncio
async def test_missing_endpoint_is_reported() -> None:
    executor, _ = _executor({"demo.echo": _tool(name="demo.echo", endpoint="")})

    with pytest.raises(ToolExecutorError, match="runtime_endpoint"):
        await _execute(executor, "demo.echo")


@pytest.mark.asyncio
async def test_required_scopes_enforced_when_principal_scopes_known() -> None:
    executor, endpoint_executor = _executor(
        {
            "demo.write": _tool(
                name="demo.write",
                endpoint="https://tools.example.com/mcp",
                required_scopes=["demo.write"],
            )
        }
    )

    with pytest.raises(ToolAuthorizationError, match="demo.write"):
        await _execute(executor, "demo.write", principal_scopes=frozenset({"other.scope"}))

    assert endpoint_executor.calls == []


@pytest.mark.asyncio
async def test_granted_scopes_allow_dispatch() -> None:
    executor, endpoint_executor = _executor(
        {
            "demo.write": _tool(
                name="demo.write",
                endpoint="https://tools.example.com/mcp",
                required_scopes=["demo.write"],
            )
        }
    )

    result = await _execute(executor, "demo.write", principal_scopes=frozenset({"demo.write"}))

    assert result.output == "ok:demo.write"
    assert endpoint_executor.calls[0][1] == "https://tools.example.com/mcp"


@pytest.mark.asyncio
async def test_missing_principal_scopes_skips_scope_check() -> None:
    """内部调用不传凭据集合：跳过判定，保持引入该逻辑前的行为。"""
    executor, endpoint_executor = _executor(
        {
            "demo.write": _tool(
                name="demo.write",
                endpoint="https://tools.example.com/mcp",
                required_scopes=["demo.write"],
            )
        }
    )

    await _execute(executor, "demo.write")

    assert len(endpoint_executor.calls) == 1


# ---------------------------------------------------------------------------
# OS 基座授权的执行边界复核（闸门 3）
#
# 注入时过滤只决定「模型看不看得见」；这里验证「即使模型指名，也不能执行」。
# ---------------------------------------------------------------------------


class _ToolAuth:
    """按预设集合返回可用工具名，模拟 grant_authorized_names.sql 的结果。"""

    def __init__(self, allowed: set[str]) -> None:
        self._allowed = allowed
        self.calls: list[tuple[str, str, list[str]]] = []

    async def authorized_names(self, tenant_id: str, user_id: str, names: list[str]) -> set[str]:
        self.calls.append((tenant_id, user_id, list(names)))
        return {name for name in names if name in self._allowed}


class _UowWithAuth(_Uow):
    def __init__(self, tools: _Tools, allowed: set[str]) -> None:
        super().__init__(tools)
        self.tool_auth = _ToolAuth(allowed)


def _authorized_executor(
    tools: dict[str, Tool], *, allowed: set[str]
) -> tuple[AuthorizedToolExecutor, _EndpointExecutor, _UowWithAuth]:
    endpoint_executor = _EndpointExecutor()
    uow = _UowWithAuth(_Tools(tools), allowed)
    executor = AuthorizedToolExecutor(uow_factory=lambda: uow, endpoint_executor=endpoint_executor)
    return executor, endpoint_executor, uow


async def _execute_with_scope(
    executor: AuthorizedToolExecutor,
    name: str,
    *,
    user_id: str | None,
    session_tool_names: frozenset[str] | None,
) -> ToolResult:
    return await executor.execute(
        _call(name),
        tenant_id="tenant-a",
        run_id=str(uuid.uuid4()),
        step_id=str(uuid.uuid4()),
        timeout_seconds=5.0,
        user_id=user_id,
        session_tool_names=session_tool_names,
    )


@pytest.mark.asyncio
async def test_tool_outside_session_scope_is_rejected_before_lookup() -> None:
    """会话配置里没有这个工具 → 直接拒绝，连注册表都不查。"""
    executor, endpoint_executor, uow = _authorized_executor(
        {"ops.list_events": _tool(name="ops.list_events", endpoint="inprocess://ops")},
        allowed={"ops.list_events"},
    )

    with pytest.raises(ToolAuthorizationError):
        await _execute_with_scope(
            executor,
            "ops.purge",
            user_id="user-1",
            session_tool_names=frozenset({"ops.list_events"}),
        )

    assert endpoint_executor.calls == []
    assert uow.tool_auth.calls == []


@pytest.mark.asyncio
async def test_tool_revoked_after_injection_is_rejected() -> None:
    """授权在会话创建后被撤销：模型仍指名也不能执行。"""
    executor, endpoint_executor, uow = _authorized_executor(
        {"ops.list_events": _tool(name="ops.list_events", endpoint="inprocess://ops")},
        allowed=set(),
    )

    with pytest.raises(ToolAuthorizationError):
        await _execute_with_scope(
            executor, "ops.list_events", user_id="user-1", session_tool_names=None
        )

    assert endpoint_executor.calls == []
    assert uow.tool_auth.calls == [("tenant-a", "user-1", ["ops.list_events"])]


@pytest.mark.asyncio
async def test_authorized_tool_executes() -> None:
    executor, endpoint_executor, _ = _authorized_executor(
        {"ops.list_events": _tool(name="ops.list_events", endpoint="inprocess://ops")},
        allowed={"ops.list_events"},
    )

    result = await _execute_with_scope(
        executor,
        "ops.list_events",
        user_id="user-1",
        session_tool_names=frozenset({"ops.list_events"}),
    )

    assert result.output == "ok:ops.list_events"
    assert len(endpoint_executor.calls) == 1


@pytest.mark.asyncio
async def test_without_subject_skips_authorization_for_internal_paths() -> None:
    """不传 user_id 时跳过授权复核（底层排障入口），保持旧装配可用。"""
    executor, endpoint_executor, uow = _authorized_executor(
        {"ops.list_events": _tool(name="ops.list_events", endpoint="inprocess://ops")},
        allowed=set(),
    )

    await _execute_with_scope(executor, "ops.list_events", user_id=None, session_tool_names=None)

    assert len(endpoint_executor.calls) == 1
    assert uow.tool_auth.calls == []
