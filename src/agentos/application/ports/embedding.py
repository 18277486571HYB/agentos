"""EmbeddingPort：文本嵌入向量生成的抽象接口。

规则：只依赖 stdlib；禁止引入任何 SDK 或框架依赖。
Infrastructure 层负责提供具体实现（OpenAI Embeddings、本地模型等）。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from agentos.domain.loop import UsageMetrics


class EmbeddingError(Exception):
    """嵌入向量生成失败时抛出的应用层错误。"""


@runtime_checkable
class EmbeddingPort(Protocol):
    """将文本转换为稠密向量的 Port 接口。"""

    async def embed(self, text: str) -> list[float]:
        """对单段文本生成嵌入向量。

        - 文本过长时由实现方截断，不抛出异常。
        - 服务不可用时抛出 EmbeddingError。
        """
        ...

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """批量生成嵌入向量，顺序与输入一一对应。

        批量调用比逐条调用更高效；实现方应利用模型 API 的批处理能力。
        """
        ...


@runtime_checkable
class UsageAwareEmbeddingPort(Protocol):
    """可选的 usage-aware 扩展，不改变 EmbeddingPort 返回类型。"""

    async def embed_with_usage(self, text: str) -> tuple[list[float], UsageMetrics | None]:
        """生成单段向量并返回同一次请求的标准化 usage。"""
        ...

    async def embed_batch_with_usage(
        self, texts: list[str]
    ) -> tuple[list[list[float]], UsageMetrics | None]:
        """批量生成向量并返回该批请求的聚合 usage。"""
        ...
