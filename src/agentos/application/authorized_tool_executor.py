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

**授权数据全部走 Run 级 AuthorizationContext（进程内缓存）**：Loop 在 Run
开始时构造一次上下文，整个 Run 复用；执行闸每次调用先比对快照版本与
TTL，落后或过期就从进程缓存重建——判定是纯内存操作，撤权最迟在下一次
工具调用生效。仅当进程缓存本身没加载该租户（进程刚启动、同步未完成）
才回退查库；查库结果仅供本次判定，不回填缓存（回填只由快照同步负责）。
"""

from __future__ import annotations

import inspect
import uuid
from collections.abc import Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol

from agentos.application.authorization_context_judge import subject_allows_tool
from agentos.application.ports.tool_executor import (
    ToolApprovalDeniedError,
    ToolApprovalRequiredError,
    ToolAuthorizationError,
    ToolExecutorError,
    ToolNotFoundError,
    ToolPrecheckPassed,
)
from agentos.domain.authorization_snapshot import (
    AuthorizationContext,
    AuthorizationSnapshotSubject,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.domain.tool import Tool
from agentos.domain.tool_authorization import SYSTEM_CODE

if TYPE_CHECKING:
    from agentos.application.policy_engine import QuotaStatus
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

# Run 级授权上下文的最大年龄：超过即强制从缓存重建。
# 与授权快照的周期对账（5 分钟）对齐，防「通知丢失 + 对账未到」的极端窗口。
MAX_CONTEXT_AGE = timedelta(minutes=5)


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
        user_id: str | None = None,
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
        approval_gate: Any | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._endpoint_executor = endpoint_executor
        # 未注入时跳过策略检查（旧装配、纯单测）；Worker 装配点会注入真实实例。
        self._policy_engine = policy_engine
        self._quota_service = quota_service
        # 工具执行审批闸（human-in-the-loop）；未注入时跳过审批判定。
        # Worker 装配点按租户设置构造，policy=none 时闸内部短路，零查询。
        self._approval_gate = approval_gate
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
        authorization_context: AuthorizationContext | None = None,
        operation_id: str | None = None,
        approval_policy: str = "none",
        approval_timeout_seconds: int = 900,
        dry_run: bool = False,
    ) -> ToolResult:
        """解析工具 → 校验会话范围与授权 → 校验权限快照 → 审批闸 → 分派执行。

        ``authorization_context`` 是 Loop 传入的 Run 级授权上下文；缺省 None
        时执行闸自己从进程缓存构造（不行再回库），保持单测与旧装配可用。

        ``operation_id`` / ``approval_policy`` / ``approval_timeout_seconds``
        供审批闸使用：Loop 把 Operation ID 与本次租户设置传进来，gate 按
        策略裁决是否需要人工批准。未注入 gate 时三个参数被忽略。
        """
        if session_tool_names is not None and call.tool_name not in session_tool_names:
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 不在当前会话配置的工具范围内")

        tool = await self._load_tool(call.tool_name, tenant_id)
        if tool is None:
            # 注册表查询的 WHERE 已含「ACTIVE ∧ 未被本租户下线」，None 即工具
            # 不存在或被下线——这一闸在查库时顺带完成，缓存不承担它。
            raise ToolNotFoundError(f"工具 {call.tool_name!r} 不存在或不可调用")

        if user_id is None:
            # 默认拒绝：没有执行主体就无法做任何授权判定，宁可拒绝也不放行。
            # 仅限不经过会话配置的底层排障入口显式绕过（见类 docstring）。
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 缺少执行主体，拒绝执行")

        # ── 三道闸：到这里只说明「模型想调」且「工具存在」，还远不够。 ──
        # 闸门 1（_assert_authorized）回答「这个身份现在能用这个工具吗」：
        #   把 Run 级授权上下文（chat-auth 下发的角色原文与部门展开结论）
        #   与工具本侧的部门范围、角色范围求交集，是数据范围与身份范围
        #   的总闸。上下文过期（快照版本落后 / 超过最大年龄）时先重建：
        #   撤销授权、调整范围后最迟在下一次工具调用生效。
        # 闸门 2（_assert_permission_snapshot）回答「这个身份持有工具要求的
        #   权限码吗」：工具 metadata 声明 required_permissions（工具要求什么），
        #   授权上下文存用户持有的权限码副本（用户有什么），做子集判定。
        #   功能权限与闸门 1 的数据/身份范围是两道独立闸：有的权限码没配
        #   数据范围照样全租户可用，反之亦然，必须都过。
        # 闸门 3（_apply_policy）回答「此刻还允许调吗」：与身份无关的运行时
        #   策略——工具是否被策略下线、租户配额（token/工具调用次数）是否
        #   耗尽。前三道闸管「人有没有资格」，这道闸管「系统现在让不让」。
        # 三道闸全部通过才解析 endpoint 发起执行；任一失败抛
        # ToolAuthorizationError，Operation 记 FAILED，不产生外部副作用。
        context = await self._fresh_context(tenant_id, user_id, authorization_context)
        await self._assert_authorized(context, call.tool_name)
        self._assert_permission_snapshot(context, tool)

        await self._apply_policy(tool=tool, tenant_id=tenant_id, run_id=run_id)

        # 闸门 4（审批，human-in-the-loop）：高危工具执行前等人批准。必须放在
        # 全部授权闸之后——不给无权调用的请求创建审批单。gate 未注入（旧装配
        # /单测）时跳过；policy=none 时 gate 内部短路，零查询。
        # 挂起抛 ToolApprovalRequiredError（Operation 保持 PENDING，Loop 写
        # 事件并转等待）；被拒抛 ToolApprovalDeniedError（本次调用记 FAILED）。
        if self._approval_gate is not None and user_id is not None:
            outcome = await self._approval_gate.evaluate(
                tool,
                tenant_id=tenant_id,
                task_id=task_id,
                run_id=run_id,
                user_id=user_id,
                tool_call_id=call.id,
                operation_id=operation_id or "",
                session_id=session_id,
                policy=approval_policy,
                timeout_seconds=approval_timeout_seconds,
            )
            if outcome.kind.value == "denied":
                raise ToolApprovalDeniedError(
                    f"工具 {call.tool_name!r} 的审批未通过（{outcome.denial_kind}），拒绝执行",
                    denial_kind=outcome.denial_kind,
                    approval_id=str(outcome.approval.id) if outcome.approval else "",
                )
            if outcome.kind.value in ("raised", "waiting_exist") and outcome.approval is not None:
                raise ToolApprovalRequiredError(
                    f"工具 {call.tool_name!r} 需要人工审批，任务等待批准后继续",
                    approval_id=str(outcome.approval.id),
                    prompt=outcome.approval.prompt,
                    expires_at=outcome.approval.expires_at.isoformat(),
                )

        endpoint = tool.runtime_endpoint
        if not endpoint:
            raise ToolExecutorError(f"工具 {call.tool_name!r} 未配置 runtime_endpoint，无法调用")
        if dry_run:
            # durable 提交前的执行闸预检：全部闸（范围/主体/授权/策略/
            # 配额/审批）已放行，endpoint 未分派——真实工具零执行。
            raise ToolPrecheckPassed(f"工具 {call.tool_name!r} 执行闸预检通过（dry-run）")
        kwargs: dict[str, Any] = {
            "endpoint": endpoint,
            "tenant_id": tenant_id,
            "run_id": run_id,
            "step_id": step_id,
            "timeout_seconds": timeout_seconds,
            "session_id": session_id,
            "task_id": task_id,
            "attachments": attachments,
            "metadata": tool.metadata,
        }
        # 兼容未接受 user_id 的测试桩或旧执行器实现
        try:
            params = inspect.signature(self._endpoint_executor.execute_endpoint).parameters
            if "user_id" in params or any(
                param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values()
            ):
                kwargs["user_id"] = user_id
        except (TypeError, ValueError):
            pass
        return await self._endpoint_executor.execute_endpoint(call, **kwargs)

    async def _load_tool(self, name: str, tenant_id: str) -> Tool | None:
        """按名称取当前租户（含平台内置）的 ACTIVE 工具。"""
        uow = self._uow_factory()
        async with uow as active:
            return await active.tools.get_by_name(name, tenant_id)

    async def _fresh_context(
        self,
        tenant_id: str,
        user_id: str,
        context: AuthorizationContext | None,
    ) -> AuthorizationContext:
        """返回足够新鲜的授权上下文：版本落后或超过最大年龄即重建。

        重建来源优先级：进程缓存（O(1)，绝大多数路径）→ 回库（仅缓存未
        加载该租户时）。回库查出的用户侧结论同样组装成 Context 返回，
        但不回填缓存——回填只由快照同步负责，避免把过期结果写进内存。
        进程缓存的 tool_scope 条目由管理端变更路径维护，这里不承担。
        """
        if context is not None and self._context_is_fresh(context):
            return context

        cached = self._permission_cache.build_context(tenant_id, user_id)
        if cached is not None:
            return cached

        # 缓存未加载该租户：回库构造一次性上下文（grants 只查本工具需要的
        # 权限码子集没有意义——闸门 2 的判据是「全集包含子集」，这里直接
        # 查用户在快照里的权限码；subject 同理查主体行）。
        uow = self._uow_factory()
        async with uow as active:
            permissions = frozenset(
                await active.authorization_snapshot.user_permissions(
                    tenant_id, SYSTEM_CODE, user_id
                )
            )
            subject = await active.authorization_snapshot.subject(tenant_id, SYSTEM_CODE, user_id)
        if subject is None:
            # 副本里没有这个账号：缓存与库都无法给出「可用」，按无角色主体
            # 处理，所有范围闸与权限码闸自然拒绝（fail closed）。
            subject = AuthorizationSnapshotSubject(
                user_id=user_id,
                dept_id=None,
                unrestricted=False,
                include_self=False,
                dept_ids=(),
            )
        return AuthorizationContext(
            tenant_id=tenant_id,
            user_id=user_id,
            permissions=permissions,
            subject=subject,
            version=0,
            loaded_at=datetime.now(UTC),
        )

    def _context_is_fresh(self, context: AuthorizationContext) -> bool:
        """版本与缓存一致且未超过最大年龄；两者任一不满足都视为过期。"""
        current_version = self._permission_cache.version_for(context.tenant_id)
        if current_version is not None and current_version != context.version:
            return False
        return datetime.now(UTC) - context.loaded_at < MAX_CONTEXT_AGE

    async def _assert_authorized(self, context: AuthorizationContext, tool_name: str) -> None:
        """范围闸：上下文（角色 × 部门）与工具配置范围求交集，缓存命中时纯内存。

        与注入闸共用 ``subject_allows_tool`` 的判定语义，即
        ``grant_authorized_names.sql`` 的 ③④ 条件的 Python 载体；工具侧的
        ①②（ACTIVE、未被下线）已由 ``_load_tool`` 的查库完成。
        """
        scopes = self._permission_cache.tool_scope(context.tenant_id, tool_name)
        if scopes is None:
            # 工具范围配置不在缓存里（管理端还没动过它、或缓存被清）：
            # 回库查一次并回填进程缓存（查到的就是当前库里的完整状态，
            # 与管理端变更路径写入的形状一致，回填是安全的）。查不到视为
            # 不限定（与 SQL 口径一致——库里也没有行时同样放行）。
            uow = self._uow_factory()
            async with uow as active:
                role_codes = frozenset(
                    await active.tool_auth.list_role_scope(context.tenant_id, tool_name)
                )
                dept_ids = frozenset(
                    await active.tool_auth.list_dept_scope(context.tenant_id, tool_name)
                )
            from agentos.domain.tool_authorization import ToolScopePair

            scopes = ToolScopePair(role_codes=role_codes, dept_ids=dept_ids)
            self._permission_cache.set_tool_scope_raw(
                context.tenant_id,
                tool_name,
                role_codes=role_codes,
                dept_ids=dept_ids,
            )
        if not subject_allows_tool(context.subject, scopes):
            raise ToolAuthorizationError(f"工具 {tool_name!r} 未获授权或已不在可见范围内，拒绝执行")

    def _assert_permission_snapshot(self, context: AuthorizationContext, tool: Tool) -> None:
        """权限码闸：工具要求的 required_permissions 是否为上下文权限的子集。"""
        required = _required_permissions(tool.metadata)
        if not required:
            raise ToolAuthorizationError(f"工具 {tool.name!r} 未声明 AgentOS 权限，拒绝执行")
        if not required.issubset(context.permissions):
            missing = sorted(required - context.permissions)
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
