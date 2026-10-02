"""LocalEchoModelProvider：本地开发和单元测试用的 ModelProvider Stub。

行为规则：
- 对任何消息历史回复固定内容，不请求任何外部网络。
- 可配置为触发一次工具调用，再下一轮返回 stop，用于测试 Loop 的工具分支。
- 可配置为抛出 ModelProviderError，用于测试 Loop 的 error 分支。
- 严禁部署到 local/test 以外的环境。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from agentos.application.ports.model_provider import ModelProviderError, ModelProviderPort
from agentos.domain.loop import LoopConfig, ModelMessage, ModelResponse, ToolCall

LOGGER = logging.getLogger(__name__)

_ALLOWED_ENVIRONMENTS = {"local", "test"}


@dataclass
class LocalEchoModelProvider:
    """每次 complete() 返回预设响应的 ModelProvider Stub。

    tool_calls_sequence：按顺序配置每次调用返回的工具调用列表；
        耗尽后所有后续调用返回 stop（无工具调用）。
    fixed_reply：无工具调用时的固定回复内容。
    raise_on_call：设为 True 时，下一次 complete() 抛出 ModelProviderError。
    environment：非 local/test 时构造即拒绝，防止 Stub 跑在生产环境。
    """

    environment: str = "local"
    fixed_reply: str = "echo"
    tool_calls_sequence: list[list[ToolCall]] = field(default_factory=list)
    raise_on_call: bool = False
    _call_count: int = field(default=0, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.environment not in _ALLOWED_ENVIRONMENTS:
            raise RuntimeError(
                f"LocalEchoModelProvider 不允许在 {self.environment!r} 环境中运行"
            )

    async def complete(
        self,
        messages: list[ModelMessage],
        config: LoopConfig,
    ) -> ModelResponse:
        """返回预设响应；raise_on_call=True 时抛出 ModelProviderError。"""
        if self.raise_on_call:
            raise ModelProviderError("Stub 触发：模拟模型调用失败")

        call_index = self._call_count
        self._call_count += 1

        # 如果当前调用序号在预设工具调用列表范围内，返回带工具调用的响应
        if call_index < len(self.tool_calls_sequence):
            tool_calls = tuple(self.tool_calls_sequence[call_index])
            LOGGER.debug(
                "Stub 返回工具调用",
                extra={"call_index": call_index, "tools": [tc.tool_name for tc in tool_calls]},
            )
            return ModelResponse(
                content="",
                tool_calls=tool_calls,
                finish_reason="tool_calls",
            )

        # 工具序列耗尽，返回 stop
        LOGGER.debug("Stub 返回 stop", extra={"call_index": call_index, "reply": self.fixed_reply})
        return ModelResponse(
            content=self.fixed_reply,
            tool_calls=(),
            finish_reason="stop",
        )


# 验证 Stub 满足 Port Protocol（运行时类型检查）
def _assert_protocol_satisfied() -> None:
    from agentos.application.ports.model_provider import ModelProviderPort

    _stub: ModelProviderPort = LocalEchoModelProvider()  # type: ignore[assignment]
    assert isinstance(_stub, ModelProviderPort)
