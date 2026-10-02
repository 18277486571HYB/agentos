"""LocalEchoToolExecutor：本地开发和单元测试用的 ToolExecutor Stub。

行为规则：
- 对任何工具调用返回预设的 output 字符串，不请求任何外部网络或 gRPC。
- 可配置为对指定工具名称抛出 ToolExecutorError，用于测试 Loop 的工具失败分支。
- 可配置为触发超时错误，用于测试 ToolTimeoutError 分支。
- 严禁部署到 local/test 以外的环境。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolExecutorPort,
    ToolNotFoundError,
    ToolTimeoutError,
)
from agentos.domain.loop import ToolCall, ToolResult

LOGGER = logging.getLogger(__name__)

_ALLOWED_ENVIRONMENTS = {"local", "test"}


@dataclass
class LocalEchoToolExecutor:
    """返回预设结果的 ToolExecutor Stub。

    fixed_output：所有工具调用返回的默认输出内容。
    error_tools：工具名称到错误类型的映射；支持 "not_found"、"auth"、"timeout"、"error"。
    environment：非 local/test 时构造即拒绝。
    """

    environment: str = "local"
    fixed_output: str = "tool_result"
    error_tools: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.environment not in _ALLOWED_ENVIRONMENTS:
            raise RuntimeError(
                f"LocalEchoToolExecutor 不允许在 {self.environment!r} 环境中运行"
            )

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
    ) -> ToolResult:
        """返回预设结果，或根据 error_tools 配置抛出对应错误。"""
        LOGGER.debug(
            "Stub 工具执行",
            extra={
                "tool_name": call.tool_name,
                "tenant_id": tenant_id,
                "run_id": run_id,
            },
        )
        error_type = self.error_tools.get(call.tool_name)
        if error_type == "not_found":
            raise ToolNotFoundError(f"工具 {call.tool_name!r} 不存在（Stub 触发）")
        if error_type == "auth":
            raise ToolAuthorizationError(f"工具 {call.tool_name!r} 无权调用（Stub 触发）")
        if error_type == "timeout":
            raise ToolTimeoutError(f"工具 {call.tool_name!r} 调用超时（Stub 触发）")
        if error_type == "error":
            raise ToolExecutorError(f"工具 {call.tool_name!r} 执行失败（Stub 触发）")

        return ToolResult(
            tool_call_id=call.id,
            output=self.fixed_output,
            error=None,
        )


# 验证 Stub 满足 Port Protocol（运行时类型检查）
def _assert_protocol_satisfied() -> None:
    _stub: ToolExecutorPort = LocalEchoToolExecutor()  # type: ignore[assignment]
    assert isinstance(_stub, ToolExecutorPort)
