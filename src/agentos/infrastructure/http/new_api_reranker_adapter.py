"""Reranker adapter for New API's OpenAI-compatible rerank endpoint."""

from __future__ import annotations

import logging
import uuid
from typing import Any

from agentos.application.ports.reranker import RankedCandidate, RerankerError
from agentos.domain.loop import UsageMetrics, UsageOperation
from agentos.infrastructure.ai.adapter import AIUsageAdapter
from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter

LOGGER = logging.getLogger(__name__)
_MAX_CANDIDATES = 200


class NewApiRerankerAdapter:
    """Implement RerankerPort through POST /v1/rerank."""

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

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        ranked, _usage = await self.rerank_with_usage(query, candidates, top_k=top_k)
        return ranked

    async def rerank_with_usage(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> tuple[list[RankedCandidate], UsageMetrics | None]:
        if not candidates:
            return [], None
        effective_top_k = min(top_k, len(candidates))
        operation_id = str(uuid.uuid4())
        payload: dict[str, Any] = {
            "model": self._model,
            "query": query,
            "documents": candidates[:_MAX_CANDIDATES],
            "top_n": effective_top_k,
        }
        try:
            body, _ = await self._client.post_json("/rerank", payload, operation_id=operation_id)
        except NewApiError as exc:
            LOGGER.warning("New API rerank request failed", extra={"operation_id": operation_id})
            raise RerankerError("New API rerank request failed") from exc

        raw_results = body.get("results")
        if not isinstance(raw_results, list):
            raise RerankerError("New API returned an invalid rerank response")
        ranked: list[RankedCandidate] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            try:
                raw_score = item.get("relevance_score", item.get("score"))
                if raw_score is None:
                    raise ValueError("missing relevance score")
                index = int(item["index"])
                score = float(raw_score)
            except (KeyError, TypeError, ValueError) as exc:
                raise RerankerError("New API returned an invalid rerank result") from exc
            if 0 <= index < len(candidates):
                ranked.append(RankedCandidate(index=index, score=score))
        ranked.sort(key=lambda result: result.score, reverse=True)
        usage = self._usage_adapter.extract_usage(
            body,
            operation=UsageOperation.RERANK,
        )
        return ranked[:effective_top_k], usage
