"""Stable AI adapter boundary used by all AgentOS composition roots."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from agentos.application.ports.context_compressor import ContextCompressorPort
from agentos.application.ports.embedding import EmbeddingPort
from agentos.application.ports.reranker import RerankerPort
from agentos.domain.loop import UsageMetrics, UsageOperation
from agentos.runtime.model_gateway import ProviderAdapter


class AIUsageAdapter(Protocol):
    """将供应商响应转换为统一用量，不负责定价或持久化。"""

    def extract_usage(
        self,
        response: Mapping[str, object],
        *,
        operation: UsageOperation = UsageOperation.CHAT,
    ) -> UsageMetrics | None:
        """未知或无有效计量字段时返回 None，不猜测零消耗。"""
        ...


@dataclass(frozen=True, slots=True)
class AIAdapterBundle:
    """All model capabilities supplied by one configured AI adapter."""

    model: ProviderAdapter
    embedding: EmbeddingPort
    compressor: ContextCompressorPort
    reranker: RerankerPort
    name: str
    usage: AIUsageAdapter


class AIAdapterBuilder(Protocol):
    """Factory for a configured concrete AI adapter."""

    def __call__(self, *, config: object, http_client: object) -> AIAdapterBundle:
        """Build one adapter bundle using shared process resources."""
        ...
