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

import uuid
from collections.abc import Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol

from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tool import Tool

if TYPE_CHECKING:
    from agentos.application.policy_engine import QuotaStatus
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


class PolicyEngineProtocol(Protocol):
    """PolicyEngine 的最小接口，避免应用层互相直接依赖具体类。"""

    async def check(
        self,
        *,
        tool: Tool,
        tenant_id: str,
        run_id: uuid.UUID,
        current_quota: QuotaStatus,
        existing_approval: bool = False,
    ) -> Any: ...


class QuotaServiceProtocol(Protocol):
    async def get_quota_status(self, *, tenant_id: str, window_hours: int = 1) -> QuotaStatus: ...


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

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        endpoint_executor: EndpointToolExecutor,
        policy_engine: PolicyEngineProtocol | None = None,
        quota_service: QuotaServiceProtocol | None = None,
        approval_ttl_seconds: float = 3600.0,
    ) -> None:
        self._uow_factory = uow_factory
        self._endpoint_executor = endpoint_executor
        # 未注入时跳过策略检查（旧装配、纯单测）；Worker 装配点会注入真实实例。
        self._policy_engine = policy_engine
        self._quota_service = quota_service
        self._approval_ttl_seconds = approval_ttl_seconds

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
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 不在当前会话配置的工具范围内")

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

        await self._apply_policy(
            tool=tool,
            tenant_id=tenant_id,
            run_id=run_id,
            task_id=task_id,
            step_id=step_id,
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
            raise ToolAuthorizationError(f"工具 {tool_name!r} 未获授权或已不在可见范围内，拒绝执行")

    async def _apply_policy(
        self,
        *,
        tool: Tool,
        tenant_id: str,
        run_id: str,
        task_id: str | None,
        step_id: str,
    ) -> None:
        """策略检查：不可用 / 配额耗尽 → 拒绝；高风险工具 → 先审批。

        未注入 PolicyEngine 时直接返回（旧装配与纯单测路径）。任何拒绝都在
        发出外部副作用之前发生，调用方据此把 Operation 记为 FAILED。
        """
        if self._policy_engine is None:
            return

        quota = await self._quota(tenant_id)
        existing = False
        run_uuid = _parse_uuid(run_id)
        task_uuid = _parse_uuid(task_id)
        if tool.requires_approval:
            if task_uuid is None:
                raise ToolAuthorizationError(
                    f"工具 {tool.name!r} 风险等级为 {tool.risk_level}，需要人工审批，"
                    "但当前调用没有关联 Task，无法发起审批"
                )
            uow = self._uow_factory()
            async with uow as active:
                existing = await active.approvals.has_approved(
                    tenant_id=tenant_id, task_id=task_uuid, tool_name=tool.name
                )

        result = await self._policy_engine.check(
            tool=tool,
            tenant_id=tenant_id,
            run_id=run_uuid or uuid.uuid4(),
            current_quota=quota,
            existing_approval=existing,
        )
        decision = str(getattr(result.decision, "value", result.decision))
        if decision == "deny":
            raise ToolAuthorizationError(result.reason)
        if decision == "require_approval":
            approval_id = await self._request_approval(
                tool=tool,
                tenant_id=tenant_id,
                run_uuid=run_uuid,
                task_uuid=task_uuid,
                step_id=step_id,
            )
            raise ToolAuthorizationError(
                f"工具 {tool.name!r} 需要人工审批（审批单 {approval_id}）。"
                "批准后重新提交该任务即可执行。"
            )

    async def _quota(self, tenant_id: str) -> QuotaStatus:
        """配额快照；未配置配额系统时按「无限制」处理（limit=0 的语义）。"""
        from agentos.application.policy_engine import QuotaStatus

        if self._quota_service is None:
            return QuotaStatus(
                tenant_id=tenant_id,
                token_used=0,
                token_limit=0,
                tool_calls_used=0,
                tool_calls_limit=0,
            )
        return await self._quota_service.get_quota_status(tenant_id=tenant_id)

    async def _request_approval(
        self,
        *,
        tool: Tool,
        tenant_id: str,
        run_uuid: uuid.UUID | None,
        task_uuid: uuid.UUID | None,
        step_id: str,
    ) -> str:
        """创建 PENDING 审批单并返回其 ID；已存在 PENDING 时复用，避免重复刷单。"""
        from agentos.domain.approval import Approval

        assert task_uuid is not None and run_uuid is not None  # 调用方已校验
        uow = self._uow_factory()
        async with uow as active:
            pending = await active.approvals.list_pending_by_task(task_uuid, tenant_id)
            for item in pending:
                if item.metadata.get("tool_name") == tool.name:
                    return str(item.id)
            approval = Approval.create(
                tenant_id=tenant_id,
                task_id=task_uuid,
                run_id=run_uuid,
                step_id=_parse_uuid(step_id),
                prompt=f"允许执行工具 {tool.name}（风险等级 {tool.risk_level}）？",
                expires_at=datetime.now(UTC) + timedelta(seconds=self._approval_ttl_seconds),
                metadata={"tool_name": tool.name, "risk_level": str(tool.risk_level)},
            )
            await active.approvals.save(approval)
            await active.commit()
        return str(approval.id)


def _required_scopes(metadata: dict[str, object]) -> frozenset[str]:
    """从工具 metadata 读取插件声明的权限集合；缺失或非法视为空集。"""
    raw = metadata.get("required_scopes")
    if not isinstance(raw, (list, tuple)):
        return frozenset()
    return frozenset(str(item) for item in raw if isinstance(item, str))


def _parse_uuid(value: str | None) -> uuid.UUID | None:
    if not value:
        return None
    try:
        return uuid.UUID(value)
    except (ValueError, AttributeError):
        return None
