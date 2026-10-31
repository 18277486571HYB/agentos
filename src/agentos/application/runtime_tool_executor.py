"""RuntimeToolExecutor：解析工具定义、校验权限，再分派给真正的执行器。

职责边界：
- 应用层只做「查注册表 → 校验会话范围与工具授权 → 校验 required_scopes → 分派」，
  不引入 gRPC / SQL。
- 基础设施层的 ``GrpcToolWorkerExecutor`` 负责 inprocess:// 与 grpc:// 的实际执行
  （它内部再委托 ``InProcessToolExecutor``）。

为什么需要这一层：Worker 此前只装配了 ``InProcessToolExecutor``，外部
``grpc://`` 插件虽然能上传、能安装、能出现在模型工具列表里，但一执行就失败——
注册表里有工具，执行链路里却没有路由。路由与权限判定放在应用层，装配点
只需注入执行器与 UoW 工厂。

**授权在这里而不是只在注入处判定**：``TaskLoopRunner`` 加载工具 schema 时会按
``os_tool_grants`` 过滤一次（模型看不到未授权的工具），但注入只是「模型看不看得见」，
不是「能不能执行」。模型幻觉、提示注入、Recovery 重放的历史 tool_call 都可能
指名一个本轮未注入的工具。因此执行边界必须独立复核：

    会话范围（session tool_names） ∧ 当前授权（visibility + os_tool_grants）
"""

from __future__ import annotations

from collections.abc import Callable, Collection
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
    """按注册表里的 runtime_endpoint 分派执行，并强制会话范围与授权。

    ``principal_scopes`` 为 None 表示调用方未提供权限集合（内部调用、旧装配），
    此时不做 scope 判定——内置工具本身 required_scopes 为空集，判定恒通过，
    行为与引入该逻辑之前一致；真实请求路径由 API 传入已认证凭据的 scopes。

    ``user_id`` 与 ``session_tool_names`` 是 OS 基座授权的执行边界复核：
    - ``session_tool_names`` 非 None 时，工具必须在该会话配置的工具列表内；
    - ``user_id`` 非 None 时，工具必须仍在 ``grant_authorized_names.sql`` 的
      可用集合内（覆盖 ACTIVE、租户下线、visibility、os_tool_grants）。
    两者为 None 时跳过对应检查，仅用于不经过会话配置的底层排障入口。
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
        user_id: str | None = None,
        session_tool_names: Collection[str] | None = None,
    ) -> ToolResult:
        """解析工具 → 校验会话范围与授权 → 校验 required_scopes → 分派执行。"""
        if session_tool_names is not None and call.tool_name not in session_tool_names:
            raise ToolAuthorizationError(
                f"工具 {call.tool_name!r} 不在当前会话配置的工具范围内"
            )

        tool = await self._load_tool(call.tool_name, tenant_id)
        if tool is None:
            raise ToolNotFoundError(f"工具 {call.tool_name!r} 不存在或不可调用")

        if user_id is not None:
            await self._assert_authorized(tenant_id, user_id, call.tool_name)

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

    async def _assert_authorized(self, tenant_id: str, user_id: str, tool_name: str) -> None:
        """执行前按当前授权状态复核；撤销后即使模型仍指名也不能执行。

        与注入时用的是同一条语句（``grant_authorized_names.sql``），不另写判据。
        """
        uow = self._uow_factory()
        async with uow as active:
            allowed = await active.tool_auth.authorized_names(tenant_id, user_id, [tool_name])
        if tool_name not in allowed:
            raise ToolAuthorizationError(
                f"工具 {tool_name!r} 未获授权或已不在可见范围内，拒绝执行"
            )


def _required_scopes(metadata: dict[str, object]) -> frozenset[str]:
    """从工具 metadata 读取插件声明的权限集合；缺失或非法视为空集。"""
    raw = metadata.get("required_scopes")
    if not isinstance(raw, (list, tuple)):
        return frozenset()
    return frozenset(str(item) for item in raw if isinstance(item, str))
