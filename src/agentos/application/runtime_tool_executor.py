"""RuntimeToolExecutor：解析工具定义、校验权限，再分派给真正的执行器。

职责边界：
- 应用层只做「查注册表 → 校验 required_scopes → 分派」，不引入 gRPC / SQL。
- 基础设施层的 ``GrpcToolWorkerExecutor`` 负责 inprocess:// 与 grpc:// 的实际执行
  （它内部再委托 ``InProcessToolExecutor``）。

为什么需要这一层：Worker 此前只装配了 ``InProcessToolExecutor``，外部
``grpc://`` 插件虽然能上传、能安装、能出现在模型工具列表里，但一执行就失败——
注册表里有工具，执行链路里却没有路由。路由与权限判定放在应用层，装配点
只需注入执行器与 UoW 工厂。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tool import Tool

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


class EndpointToolExecutor(Protocol):
    """能按已解析 endpoint 执行工具的执行器（GrpcToolWorkerExecutor 实现此协议）。"""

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
        attachments: list[InlineAttachment] | None = None,
    ) -> ToolResult: ...


class RuntimeToolExecutor:
    """按注册表里的 runtime_endpoint 分派执行，并强制插件声明的 required_scopes。

    ``principal_scopes`` 为 None 表示调用方未提供权限集合（内部调用、旧装配），
    此时不做 scope 判定——内置工具本身 required_scopes 为空集，判定恒通过，
    行为与引入该逻辑之前一致；真实请求路径由 API 传入已认证凭据的 scopes。
    """

    def __init__(self, *, uow_factory: UowFactory, endpoint_executor: EndpointToolExecutor) -> None:
        self._uow_factory = uow_factory
        self._endpoint_executor = endpoint_executor

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
        session_id: str | None = None,
        task_id: str | None = None,
        attachments: list[InlineAttachment] | None = None,
        principal_scopes: frozenset[str] | None = None,
    ) -> ToolResult:
        """解析工具 → 校验权限 → 分派执行。"""
        tool = await self._load_tool(call.tool_name, tenant_id)
        if tool is None:
            raise ToolNotFoundError(f"工具 {call.tool_name!r} 不存在或不可调用")

        if principal_scopes is not None:
            required = _required_scopes(tool.metadata)
            if not required.issubset(principal_scopes):
                missing = sorted(required - principal_scopes)
                raise ToolAuthorizationError(
                    f"工具 {call.tool_name!r} 需要权限 {missing}，当前凭据不具备"
                )

        endpoint = tool.runtime_endpoint
        if not endpoint:
            raise ToolExecutorError(f"工具 {call.tool_name!r} 未配置 runtime_endpoint，无法调用")

        return await self._endpoint_executor.execute_endpoint(
            call,
            endpoint=endpoint,
            tenant_id=tenant_id,
            run_id=run_id,
            step_id=step_id,
            timeout_seconds=timeout_seconds,
            session_id=session_id,
            task_id=task_id,
            attachments=attachments,
        )

    async def _load_tool(self, name: str, tenant_id: str) -> Tool | None:
        """按名称取当前租户（含平台内置）的 ACTIVE 工具。"""
        uow = self._uow_factory()
        async with uow as active:
            return await active.tools.get_by_name(name, tenant_id)


def _required_scopes(metadata: dict[str, object]) -> frozenset[str]:
    """从工具 metadata 读取插件声明的权限集合；缺失或非法视为空集。"""
    raw = metadata.get("required_scopes")
    if not isinstance(raw, (list, tuple)):
        return frozenset()
    return frozenset(str(item) for item in raw if isinstance(item, str))
