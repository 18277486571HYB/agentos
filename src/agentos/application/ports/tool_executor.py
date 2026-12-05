"""ToolExecutor Port：工具执行的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何 HTTP 客户端、gRPC stub 或框架依赖。
Infrastructure 层负责提供具体实现（本地工具、gRPC Tool Worker 等）。
"""

from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult

if TYPE_CHECKING:
    from agentos.domain.authorization_snapshot import AuthorizationContext


class ToolExecutorError(Exception):
    """工具执行失败时抛出的应用层错误。包含脱敏的失败原因，不含凭据或敏感参数。"""


class ToolNotFoundError(ToolExecutorError):
    """请求的工具名称不存在或不在当前租户的可用列表中。"""


class ToolAuthorizationError(ToolExecutorError):
    """当前执行上下文无权调用指定工具。"""


class ToolTimeoutError(ToolExecutorError):
    """工具调用超过 LoopConfig.tool_timeout_seconds 设定的超时上限。"""


class ToolApprovalRequiredError(ToolExecutorError):
    """工具调用需要人工审批，已创建（或已存在）PENDING 审批单，本次调用挂起。

    携带审批单信息供上层写事件与展示；携带字段不含敏感参数。
    """

    def __init__(
        self,
        message: str,
        *,
        approval_id: str,
        prompt: str,
        expires_at: str,
    ) -> None:
        super().__init__(message)
        self.approval_id = approval_id
        self.prompt = prompt
        self.expires_at = expires_at


class ToolApprovalDeniedError(ToolExecutorError):
    """工具调用被人工拒绝或审批已过期，本次调用不得执行。

    Loop 将该调用记为 FAILED 并以 [error] 反馈给模型；denial_kind
    区分 rejected / expired / previously_denied（同任务拒绝过同工具）。
    """

    def __init__(self, message: str, *, denial_kind: str, approval_id: str = "") -> None:
        super().__init__(message)
        self.denial_kind = denial_kind
        self.approval_id = approval_id


class ToolPrecheckPassed(Exception):
    """执行闸预检（dry-run）通过：全部闸已放行、endpoint 未被分派。

    durable 提交前的预检信号：AuthorizedToolExecutor 在 dry_run=True 且
    闸全部通过后、调用 endpoint 之前抛出本异常——真实工具零执行、
    副作用零发生。Loop 捕获即视为预检通过，随后提交 Execution。
    非 ToolExecutorError 子类：避免被既有 except ToolExecutorError
    分支误判为执行失败。
    """


@runtime_checkable
class ToolExecutor(Protocol):
    """执行单次 ToolCall 并返回 ToolResult 的 Port 接口。

    实现者：生产环境使用 MCP Streamable HTTP（外部插件）或 InProcessToolExecutor（内置工具）。

    安全约束：
    - 不得将原始 JWT 或用户凭据传递给外部工具服务；
      插件调用的鉴权由插件自身声明的请求头承担，与用户凭据隔离。
    - 不得在日志中记录 ToolCall.args 的敏感字段。
    """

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
        """执行工具调用并返回结果。

        - 工具不存在时抛出 ToolNotFoundError。
        - 无权调用时抛出 ToolAuthorizationError。
        - 超时时抛出 ToolTimeoutError。
        - 其他执行错误抛出 ToolExecutorError。

        ``session_id`` / ``task_id`` / ``attachments`` / ``user_id`` / ``session_tool_names``
        是 Runtime 注入的可信执行上下文；模型不能自行伪造。``user_id`` 用于
        复核当前用户授权，``session_tool_names`` 用于复核会话允许的工具范围。

        ``authorization_context`` 是 Runtime 在 Run 开始时构造的授权上下文
        （权限码集合 × 角色/部门展开），执行闸据此做纯内存判定；缺省 None
        时实现方自行从进程缓存构造或回库。它不是永久授权凭证，新鲜度由
        实现方按快照版本与 TTL 校验。

        ``operation_id`` / ``approval_policy`` / ``approval_timeout_seconds``
        供工具执行审批闸使用：Runtime 传入 Operation ID 与租户审批设置，
        实现方按策略裁决是否需要人工批准（policy=none 时无开销）。

        ``dry_run=True`` 时只做闸序判定、不真正分派 endpoint：全部闸通过后
        抛 ``ToolPrecheckPassed``，闸拒绝时照常抛对应错误。durable 工具在
        提交 Execution 前用它完成授权/审批预检，保证副作用零发生。

        工具调用授权只由 required_permissions + 本地权限快照判定；令牌里的
        权限清单不参与，那条链路已废弃（角色与权限分配全部在 chat-auth 内部完成）。
        """
        ...
