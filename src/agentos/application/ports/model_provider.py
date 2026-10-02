"""ModelProvider Port：模型推理的抽象接口。

规则：只依赖 stdlib、Domain 类型和 Application 错误；禁止引入任何 LLM SDK、HTTP 客户端或框架依赖。
Infrastructure 层负责提供具体实现（OpenAI、Anthropic、本地 stub 等）。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from agentos.domain.loop import LoopConfig, ModelMessage, ModelResponse


class ModelProviderError(Exception):
    """模型调用失败时抛出的应用层错误。包含脱敏的失败原因，不含原始 Token 或密钥。"""


class ModelRateLimitError(ModelProviderError):
    """触发限速，调用方可按退避策略重试。"""


class ModelContextLengthError(ModelProviderError):
    """对话历史超过模型上下文窗口，无法继续推理。"""


@runtime_checkable
class ModelProviderPort(Protocol):
    """从消息历史生成模型响应的 Port 接口。

    实现者：
    - 生产环境：OpenAIModelProvider、AnthropicModelProvider 等（Infrastructure 层）。
    - 本地开发/测试：LocalEchoModelProvider stub。
    """

    async def complete(
        self,
        messages: list[ModelMessage],
        config: LoopConfig,
    ) -> ModelResponse:
        """根据消息历史推理并返回完整响应。

        - 触发限速时抛出 ModelRateLimitError。
        - 上下文超限时抛出 ModelContextLengthError。
        - 其他模型端错误抛出 ModelProviderError。
        - 严禁将原始 Token、密钥或完整响应体写入日志。
        """
        ...
