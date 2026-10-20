"""RuntimeToolExecutor 单元测试：注册表解析、required_scopes 与 endpoint 分派。

这里覆盖的是「模型发起工具调用之后、真正执行之前」的那段链路：
- 工具不在租户可视范围内 → ToolNotFoundError（不落到执行器）。
- 插件声明了 required_scopes 而当前凭据不具备 → ToolAuthorizationError。
- 凭据具备 / 未提供凭据集合（内部调用）→ 交给 endpoint 执行器。
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
)
from agentos.application.runtime_tool_executor import RuntimeToolExecutor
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
    ) -> ToolResult:
        del tenant_id, run_id, step_id, timeout_seconds, session_id, task_id, attachments
        self.calls.append((call, endpoint))
        return ToolResult(tool_call_id=call.id, output=f"ok:{call.tool_name}")


def _executor(tools: dict[str, Tool]) -> tuple[RuntimeToolExecutor, _EndpointExecutor]:
    endpoint_executor = _EndpointExecutor()
    uow = _Uow(_Tools(tools))
    executor = RuntimeToolExecutor(uow_factory=lambda: uow, endpoint_executor=endpoint_executor)
    return executor, endpoint_executor


def _call(name: str) -> ToolCall:
    return ToolCall(id=f"call-{name}", tool_name=name, args={}, arguments_json="{}")


async def _execute(
    executor: RuntimeToolExecutor,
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
                name="demo.write", endpoint="grpc://127.0.0.1:50051", required_scopes=["demo.write"]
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
                name="demo.write", endpoint="grpc://127.0.0.1:50051", required_scopes=["demo.write"]
            )
        }
    )

    result = await _execute(executor, "demo.write", principal_scopes=frozenset({"demo.write"}))

    assert result.output == "ok:demo.write"
    assert endpoint_executor.calls[0][1] == "grpc://127.0.0.1:50051"


@pytest.mark.asyncio
async def test_missing_principal_scopes_skips_scope_check() -> None:
    """内部调用不传凭据集合：跳过判定，保持引入该逻辑前的行为。"""
    executor, endpoint_executor = _executor(
        {
            "demo.write": _tool(
                name="demo.write", endpoint="grpc://127.0.0.1:50051", required_scopes=["demo.write"]
            )
        }
    )

    await _execute(executor, "demo.write")

    assert len(endpoint_executor.calls) == 1
