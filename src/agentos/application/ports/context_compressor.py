"""ContextCompressorPort：对话历史压缩的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何 LLM SDK 或框架依赖。
Infrastructure 层负责提供具体实现（LLM 摘要调用）。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from agentos.domain.loop import ModelMessage, UsageMetrics


class ContextCompressorError(Exception):
    """压缩调用失败时抛出的应用层错误。"""


@runtime_checkable
class ContextCompressorPort(Protocol):
    """将一段对话历史压缩为文字摘要的 Port 接口。

    实现方通过 LLM 单次调用生成摘要；摘要将以 CONTEXT_COMPACTED 事件持久化，
    并在后续 ContextEngine 重建时作为 SYSTEM 级补充注入。
    """

    async def compress(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
    ) -> str:
        """将 messages 压缩为一段文字摘要。

        摘要应保留所有关键决策、工具调用结果和当前执行状态，
        以便模型在仅凭摘要时仍能正确续写对话。
        - 服务不可用时抛出 ContextCompressorError。
        - 返回的字符串不含任何角色前缀，直接注入 SYSTEM 消息 content。
        """
        ...


@runtime_checkable
class UsageAwareContextCompressorPort(Protocol):
    """可选的 usage-aware 扩展，不改变 ContextCompressorPort 返回类型。"""

    async def compress_with_usage(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
    ) -> tuple[str, UsageMetrics | None]:
        """压缩消息并返回同一次请求的标准化 usage。"""
        ...
