"""RerankerPort：候选文档重排序的抽象接口。

规则：只依赖 stdlib；禁止引入任何 SDK 或框架依赖。
Infrastructure 层负责提供具体实现（cross-encoder 模型、LLM 重排等）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from agentos.domain.loop import UsageMetrics


class RerankerError(Exception):
    """重排服务失败时抛出的应用层错误。"""


@dataclass(frozen=True, slots=True)
class RankedCandidate:
    """重排后的单个候选结果。"""

    index: int  # 对应输入 candidates 列表中的原始下标
    score: float  # 相关性分数，越高越相关


@runtime_checkable
class RerankerPort(Protocol):
    """对召回候选按与 query 的语义相关性重新打分排序的 Port 接口。"""

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        """对候选文本列表按与 query 的相关性重排，返回 top_k 个结果。

        返回结果按 score 降序排列；index 对应输入 candidates 的原始下标。
        - 服务不可用时抛出 RerankerError。
        - top_k 大于 candidates 长度时返回全部候选。
        """
        ...


@runtime_checkable
class UsageAwareRerankerPort(Protocol):
    """可选的 usage-aware 扩展，不改变 RerankerPort 返回类型。"""

    async def rerank_with_usage(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> tuple[list[RankedCandidate], UsageMetrics | None]:
        """重排候选并返回同一次请求的标准化 usage。"""
        ...
