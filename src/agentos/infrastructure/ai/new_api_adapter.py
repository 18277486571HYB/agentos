"""New API implementation of the unified AI adapter bundle."""

from __future__ import annotations

from typing import Any

from agentos.bootstrap.config import AppConfig
from agentos.infrastructure.ai.adapter import AIAdapterBundle
from agentos.infrastructure.ai.factory import DefaultReranker
from agentos.infrastructure.http.new_api_client import NewApiClient
from agentos.infrastructure.http.new_api_context_compressor import NewApiContextCompressor
from agentos.infrastructure.http.new_api_embedding_adapter import NewApiEmbeddingAdapter
from agentos.infrastructure.http.new_api_model_adapter import NewApiModelAdapter
from agentos.infrastructure.http.new_api_reranker_adapter import NewApiRerankerAdapter
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter


def build_new_api_adapter(*, config: object, http_client: object) -> AIAdapterBundle:
    """Build all AgentOS capabilities over one New API client."""
    typed_config = _require_config(config)
    typed_http_client = _require_http_client(http_client)
    client = NewApiClient(
        base_url=typed_config.new_api_base_url,
        api_key=typed_config.new_api_api_key,
        http_client=typed_http_client,
        timeout_seconds=typed_config.new_api_timeout_seconds,
    )
    reranker = (
        NewApiRerankerAdapter(client, model=typed_config.reranker_model)
        if typed_config.reranker_model.strip()
        else DefaultReranker()
    )
    usage_adapter = NewApiUsageAdapter()
    return AIAdapterBundle(
        model=NewApiModelAdapter(
            client,
            usage_adapter=usage_adapter,
            enable_explicit_cache_control=typed_config.enable_explicit_cache_control,
        ),
        embedding=NewApiEmbeddingAdapter(
            client,
            model=typed_config.embedding_model,
            usage_adapter=usage_adapter,
        ),
        compressor=NewApiContextCompressor(
            client,
            model=typed_config.compressor_model,
            usage_adapter=usage_adapter,
        ),
        reranker=(
            NewApiRerankerAdapter(
                client,
                model=typed_config.reranker_model,
                usage_adapter=usage_adapter,
            )
            if typed_config.reranker_model.strip()
            else reranker
        ),
        name="new_api",
        usage=usage_adapter,
    )


def _require_config(config: object) -> AppConfig:
    if not isinstance(config, AppConfig):
        raise TypeError("AI adapter config must be AppConfig")
    return config


def _require_http_client(http_client: object) -> Any:
    if not hasattr(http_client, "post") or not hasattr(http_client, "stream"):
        raise TypeError("AI adapter requires an async HTTP client")
    return http_client
