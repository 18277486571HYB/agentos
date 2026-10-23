"""ContextCompressorPort：对话历史摘要的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何 LLM SDK 或框架依赖。
Infrastructure 层负责提供具体实现（LLM 摘要调用）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from agentos.domain.errors import ContextCompressionError
from agentos.domain.loop import ModelMessage, UsageMetrics

# 旧名保留：调用方与测试仍可能按这个名字捕获压缩错误。
ContextCompressorError = ContextCompressionError


@dataclass(frozen=True, slots=True)
class CompressionOutcome:
    """一次摘要生成的结果；attempts 记录实际消耗的尝试次数。"""

    summary: str
    attempts: int
    usage: UsageMetrics | None = None


@runtime_checkable
class ContextCompressorPort(Protocol):
    """把一段对话历史压缩为语义摘要的 Port 接口。

    实现方通过 LLM 调用生成摘要；摘要以 CONTEXT_COMPACTED 事件持久化，
    并在后续 ContextEngine 重建时作为 SYSTEM 级补充注入。

    契约：返回值必须已通过 ``validate_summary`` 校验。空、超长、缺分节、
    带角色前缀，或上游返回无法解析的内容，都必须抛出
    ``ContextCompressionError``，不得返回一个「差不多能用」的字符串——
    摘要的调用方没有第二个压缩手段，拿到不合格摘要只能失败。
    """

    async def compress(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
        max_chars: int,
        max_tokens: int,
        max_attempts: int = 3,
    ) -> CompressionOutcome:
        """将 messages 压缩为一段符合格式契约的摘要。

        - ``max_chars``：摘要正文的硬上限（字符），超出即失败，不截断。
        - ``max_tokens``：请求上游时的输出 token 上限。
        - ``max_attempts``：本次调用的总尝试上限，由调用方的 Session 策略决定。
        - 可重试的上游错误由实现方在有限次数内自行重试并退避。
        - 最终失败时抛出 ``ContextCompressionError``。
        """
        ...
