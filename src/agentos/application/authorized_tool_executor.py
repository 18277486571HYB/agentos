"""AuthorizedToolExecutor：解析工具定义、校验权限，再分派给真正的执行器。

职责边界：
- 应用层只做「查注册表 → 校验会话范围与工具授权 → 校验 AgentOS 用户权限快照 → 分派」，
  不引入 MCP 客户端 / SQL。
- 基础设施层的 ``McpToolExecutor`` 负责 inprocess:// 与 http(s):// 的实际执行
  （内置工具内部再委托 ``InProcessToolExecutor``，外部插件走 MCP Streamable HTTP）。

为什么需要这一层：Worker 此前只装配了 ``InProcessToolExecutor``，外部
MCP 插件虽然能上传、能安装、能出现在模型工具列表里，但一执行就失败——
注册表里有工具，执行链路里却没有路由。路由与权限判定放在应用层，装配点
只需注入执行器与 UoW 工厂。

**授权在这里而不是只在注入处判定**：``PersistentAgentLoop`` 加载工具 schema 时会按
``grant_authorized_names.sql`` 过滤一次（模型看不到未授权的工具），但注入只是「模型看不看得见」，
不是「能不能执行」。模型幻觉、提示注入、Recovery 重放的历史 tool_call 都可能
指名一个本轮未注入的工具。因此执行边界必须独立复核：

    会话范围（session tool_names） ∧ 当前授权（grant_authorized_names.sql）
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Collection
from typing import TYPE_CHECKING, Any, Protocol

from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tool import Tool
from agentos.domain.tool_authorization import SYSTEM_CODE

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
    ) -> Any: ...


class QuotaServiceProtocol(Protocol):
    async def get_quota_status(self, *, tenant_id: str, window_hours: int = 1) -> QuotaStatus: ...


class EndpointToolExecutor(Protocol):
    """能按已解析 endpoint 执行工具的执行器（McpToolExecutor 实现此协议）。"""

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
        metadata: dict[str, Any] | None = None,
    ) -> ToolResult: ...


class AuthorizedToolExecutor:
    """按注册表里的 runtime_endpoint 分派执行，并强制会话范围与授权。

    ``user_id`` 与 ``session_tool_names`` 是 OS 基座授权的执行边界复核：
    - ``session_tool_names`` 非 None 时，工具必须在该会话配置的工具列表内；
    - ``user_id`` 是必填的执行主体；缺失时默认拒绝（fail closed），
      工具必须仍在 ``grant_authorized_names.sql`` 的可用集合内，且其
      ``required_permissions`` 必须包含在本地授权快照中。

    令牌里的权限清单不参与工具准入：角色、部门与权限分配全部在 chat-auth
    内部完成，执行期只认本地授权快照。
    """

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        endpoint_executor: EndpointToolExecutor,
        policy_engine: PolicyEngineProtocol | None = None,
        quota_service: QuotaServiceProtocol | None = None,
        permission_cache: Any | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._endpoint_executor = endpoint_executor
        # 未注入时跳过策略检查（旧装配、纯单测）；Worker 装配点会注入真实实例。
        self._policy_engine = policy_engine
        self._quota_service = quota_service
        # 进程内授权缓存；未注入时构造一个空实例，等价于「永远未命中、回退查库」。
        from agentos.application.authorization_cache import AuthorizationSnapshotCache

        self._permission_cache = permission_cache or AuthorizationSnapshotCache()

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
        user_id: str | None = None,
        session_tool_names: Collection[str] | None = None,
    ) -> ToolResult:
        """解析工具 → 校验会话范围与授权 → 校验权限快照 → 分派执行。"""
        if session_tool_names is not None and call.tool_name not in session_tool_names:
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 不在当前会话配置的工具范围内")

        tool = await self._load_tool(call.tool_name, tenant_id)
        if tool is None:
            raise ToolNotFoundError(f"工具 {call.tool_name!r} 不存在或不可调用")

        if user_id is None:
            # 默认拒绝：没有执行主体就无法做任何授权判定，宁可拒绝也不放行。
            # 仅限不经过会话配置的底层排障入口显式绕过（见类 docstring）。
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 缺少执行主体，拒绝执行")

        # ── 三道闸：到这里只说明「模型想调」且「工具存在」，还远不够。 ──
        # 闸门 1（_assert_authorized）回答「这个身份现在能用这个工具吗」：
        #   走 grant_authorized_names.sql，把授权副本（chat-auth 下发的
        #   部门/角色展开结论）与工具本侧的部门范围、角色范围求交集，
        #   是数据范围与身份范围的总闸。撤销授权、调整部门/角色范围后
        #   秒级生效——注入只是让模型看不见，闸门才是不让它执行。
        # 闸门 2（_assert_permission_snapshot）回答「这个身份持有工具要求的
        #   权限码吗」：工具 metadata 声明 required_permissions（工具要求什么），
        #   授权快照存用户持有的权限码副本（用户有什么），做子集判定。
        #   功能权限与闸门 1 的数据/身份范围是两道独立闸：有的权限码没配
        #   数据范围照样全租户可用，反之亦然，必须都过。
        # 闸门 3（_apply_policy）回答「此刻还允许调吗」：与身份无关的运行时
        #   策略——工具是否被策略下线、租户配额（token/工具调用次数）是否
        #   耗尽。前三道闸管「人有没有资格」，这道闸管「系统现在让不让」。
        # 三道闸全部通过才解析 endpoint 发起执行；任一失败抛
        # ToolAuthorizationError，Operation 记 FAILED，不产生外部副作用。
        await self._assert_authorized(tenant_id, user_id, call.tool_name)
        await self._assert_permission_snapshot(tenant_id, user_id, tool)

        await self._apply_policy(tool=tool, tenant_id=tenant_id, run_id=run_id)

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
            metadata=tool.metadata,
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
            allowed = await active.tool_auth.authorized_names(
                tenant_id, user_id, [tool_name], system_code=SYSTEM_CODE
            )
        if tool_name not in allowed:
            raise ToolAuthorizationError(f"工具 {tool_name!r} 未获授权或已不在可见范围内，拒绝执行")

    async def _assert_permission_snapshot(self, tenant_id: str, user_id: str, tool: Tool) -> None:
        """检查 chat-auth 同步到本地的 AgentOS 权限副本；快照缺失时默认拒绝。"""
        required = _required_permissions(tool.metadata)
        if not required:
            raise ToolAuthorizationError(f"工具 {tool.name!r} 未声明 AgentOS 权限，拒绝执行")
        allowed = self._permission_cache.permissions_for(tenant_id, user_id)
        if allowed is None:
            # 缓存未命中（进程刚起 / 新用户）：回退查一次库，并仅供本次判定。
            # 不回填缓存——回填只由快照同步负责，避免把过期结果写进内存。
            uow = self._uow_factory()
            async with uow as active:
                allowed = frozenset(
                    await active.authorization_snapshot.authorized_permissions(
                        tenant_id,
                        user_id,
                        sorted(required),
                        "agentos",
                    )
                )
        if not required.issubset(allowed):
            missing = sorted(required - allowed)
            raise ToolAuthorizationError(f"工具 {tool.name!r} 缺少本地授权权限：{missing}")

    async def _apply_policy(
        self,
        *,
        tool: Tool,
        tenant_id: str,
        run_id: str,
    ) -> None:
        """策略检查：工具不可用 / 配额耗尽 → 拒绝。

        未注入 PolicyEngine 时直接返回（旧装配与纯单测路径）。任何拒绝都在
        发出外部副作用之前发生，调用方据此把 Operation 记为 FAILED。

        注意这里**不做风险审批**：工具能否被调用只由可见范围与用户授权决定
        （权限码或工具范围不通过即拒绝）。风险等级
        只用于展示与后续的交互式确认，不构成准入条件。
        """
        if self._policy_engine is None:
            return

        quota = await self._quota(tenant_id)
        result = await self._policy_engine.check(
            tool=tool,
            tenant_id=tenant_id,
            run_id=_parse_uuid(run_id) or uuid.uuid4(),
            current_quota=quota,
        )
        decision = str(getattr(result.decision, "value", result.decision))
        if decision != "allow":
            raise ToolAuthorizationError(result.reason)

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


def _required_permissions(metadata: dict[str, object]) -> frozenset[str]:
    """从工具 metadata 读取 AgentOS 用户权限集合；缺失或非法视为空集。"""
    raw = metadata.get("required_permissions")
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
