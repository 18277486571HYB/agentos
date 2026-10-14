"""Embedding adapter for New API's OpenAI-compatible endpoint."""

from __future__ import annotations

import logging
import uuid

from agentos.application.ports.embedding import EmbeddingError
from agentos.domain.loop import UsageMetrics, UsageOperation
from agentos.infrastructure.ai.adapter import AIUsageAdapter
from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter

LOGGER = logging.getLogger(__name__)


class NewApiEmbeddingAdapter:
    """Implement EmbeddingPort through POST /v1/embeddings."""

    def __init__(
        self,
        client: NewApiClient,
        *,
        model: str,
        usage_adapter: AIUsageAdapter | None = None,
    ) -> None:
        self._client = client
        self._model = model
        self._usage_adapter = usage_adapter if usage_adapter is not None else NewApiUsageAdapter()

    async def embed(self, text: str) -> list[float]:
        result, _usage = await self.embed_with_usage(text)
        return result

    async def embed_with_usage(self, text: str) -> tuple[list[float], UsageMetrics | None]:
        result, usage = await self.embed_batch_with_usage([text])
        return result[0], usage

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        result, _usage = await self.embed_batch_with_usage(texts)
        return result

    async def embed_batch_with_usage(
        self, texts: list[str]
    ) -> tuple[list[list[float]], UsageMetrics | None]:
        if not texts:
            return [], None
        operation_id = str(uuid.uuid4())
        try:
            body, _ = await self._client.post_json(
                "/embeddings",
                {"model": self._model, "input": texts},
                operation_id=operation_id,
            )
        except NewApiError as exc:
            LOGGER.warning("New API embedding request failed", extra={"operation_id": operation_id})
            raise EmbeddingError("New API embedding request failed") from exc

        data = body.get("data")
        if not isinstance(data, list) or len(data) != len(texts):
            raise EmbeddingError("New API returned an invalid embedding count")
        ordered: list[tuple[int, list[float]]] = []
        for fallback_index, item in enumerate(data):
            if not isinstance(item, dict) or not isinstance(item.get("embedding"), list):
                raise EmbeddingError("New API returned an invalid embedding vector")
            raw_index = item.get("index", fallback_index)
            try:
                index = int(raw_index)
                vector = [float(value) for value in item["embedding"]]
            except (TypeError, ValueError) as exc:
                raise EmbeddingError("New API returned an invalid embedding vector") from exc
            ordered.append((index, vector))
        ordered.sort(key=lambda item: item[0])
        vectors = [vector for _, vector in ordered]
        if len(vectors) != len(texts) or any(not vector for vector in vectors):
            raise EmbeddingError("New API returned empty embedding vectors")
        usage = self._usage_adapter.extract_usage(
            body,
            operation=UsageOperation.EMBEDDING,
        )
        return vectors, usage
