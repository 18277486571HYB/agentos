"""Configuration-driven selection of concrete AI adapters."""

from __future__ import annotations

from typing import Any

from agentos.application.ports.reranker import RankedCandidate
from agentos.bootstrap.config import AppConfig
from agentos.infrastructure.ai.adapter import AIAdapterBuilder, AIAdapterBundle


class DefaultReranker:
    """Keep vector-retrieval order when no reranker model is configured."""

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        del query
        return [
            RankedCandidate(index=index, score=float(len(candidates) - index))
            for index in range(min(top_k, len(candidates)))
        ]


class AIAdapterFactory:
    """Resolve one concrete adapter from configuration.

    Concrete builders are registered in one place. Runtime and composition roots
    only depend on the returned AIAdapterBundle, so changing the provider does not
    require edits in task execution, context retrieval, or console flows.
    """

    def __init__(self, *, default_name: str = "new_api") -> None:
        self._default_name = _normalize_name(default_name)
        self._builders: dict[str, AIAdapterBuilder] = {}

    def register(self, name: str, builder: AIAdapterBuilder) -> None:
        self._builders[_normalize_name(name)] = builder

    def build(self, *, config: AppConfig, http_client: Any) -> AIAdapterBundle:
        configured_name = getattr(config, "ai_adapter", "")
        name = _normalize_name(configured_name) if configured_name.strip() else self._default_name
        builder = self._builders.get(name)
        if builder is None:
            raise RuntimeError(f"未注册 AI 适配器：{name}")
        return builder(config=config, http_client=http_client)


def build_ai_adapter(config: AppConfig, *, http_client: Any) -> AIAdapterBundle:
    """Build the configured adapter, defaulting to New API."""
    from agentos.infrastructure.ai.new_api_adapter import build_new_api_adapter

    factory = AIAdapterFactory()
    factory.register("new_api", build_new_api_adapter)
    factory.register("new-api", build_new_api_adapter)
    return factory.build(config=config, http_client=http_client)


def _normalize_name(name: str) -> str:
    return name.strip().lower().replace("-", "_")
