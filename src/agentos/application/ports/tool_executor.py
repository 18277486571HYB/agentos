"""ToolExecutor Port：工具执行的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何 HTTP 客户端、gRPC stub 或框架依赖。
Infrastructure 层负责提供具体实现（本地工具、gRPC Tool Worker 等）。
"""

from __future__ import annotations

from collections.abc import Collection
from typing import Protocol, runtime_checkable

from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult


class ToolExecutorError(Exception):
    """工具执行失败时抛出的应用层错误。包含脱敏的失败原因，不含凭据或敏感参数。"""


class ToolNotFoundError(ToolExecutorError):
    """请求的工具名称不存在或不在当前租户的可用列表中。"""


class ToolAuthorizationError(ToolExecutorError):
    """当前执行上下文无权调用指定工具。"""


class ToolTimeoutError(ToolExecutorError):
    """工具调用超过 LoopConfig.tool_timeout_seconds 设定的超时上限。"""


@runtime_checkable
class ToolExecutorPort(Protocol):
    """执行单次 ToolCall 并返回 ToolResult 的 Port 接口。

    实现者：生产环境使用 gRPC Tool Worker 或 InProcessToolExecutor。

    安全约束：
    - 不得将原始 JWT 或用户凭据传递给 Tool Worker；
      必须使用与 Run、Step、Tool、租户绑定的短期执行 capability。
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
        principal_scopes: frozenset[str] | None = None,
        user_id: str | None = None,
        session_tool_names: Collection[str] | None = None,
    ) -> ToolResult:
        """执行工具调用并返回结果。

        - 工具不存在时抛出 ToolNotFoundError。
        - 无权调用时抛出 ToolAuthorizationError。
        - 超时时抛出 ToolTimeoutError。
        - 其他执行错误抛出 ToolExecutorError。

        ``session_id`` / ``task_id`` / ``attachments`` / ``user_id`` / ``session_tool_names``
        是 Runtime 注入的可信执行上下文；模型不能自行伪造。``user_id`` 用于
        复核当前用户授权，``session_tool_names`` 用于复核会话允许的工具范围。

        ``principal_scopes`` 是提交者令牌的权限集合，用于校验插件工具声明的
        required_scopes；None 表示调用方未提供权限，不做该项校验。
        """
        ...
