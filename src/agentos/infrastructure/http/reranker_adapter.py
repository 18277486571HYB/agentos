"""HttpRerankerAdapter: RerankerPort via a cross-encoder HTTP service.

Expected service contract (POST /rerank):
  Request:  {"query": "...", "candidates": ["...", "..."], "top_k": 5}
  Response: {"results": [{"index": 0, "score": 0.92}, ...]}

Results are returned sorted by score descending, matching the RerankerPort contract.
Uses httpx.AsyncClient for non-blocking IO; the client is injected so it can be
shared across adapters and closed cleanly on shutdown.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx

from agentos.application.ports.reranker import RankedCandidate, RerankerError

LOGGER = logging.getLogger(__name__)

# Hard cap: never send more candidates than this to the reranker service.
_MAX_CANDIDATES = 200


class HttpRerankerAdapter:
    """RerankerPort backed by an HTTP cross-encoder microservice.

    base_url: root URL of the reranker service, e.g. http://reranker:8000
    http_client: shared httpx.AsyncClient; caller is responsible for lifecycle.
    timeout_seconds: per-request timeout; reranker is typically fast (<500ms).
    """

    def __init__(
        self,
        base_url: str,
        http_client: httpx.AsyncClient,
        timeout_seconds: float = 5.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._client = http_client
        self._timeout = timeout_seconds

    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        """POST /rerank and return top_k results sorted by score descending."""
        if not candidates:
            return []

        effective_top_k = min(top_k, len(candidates))
        payload: dict[str, Any] = {
            "query": query,
            "candidates": candidates[:_MAX_CANDIDATES],
            "top_k": effective_top_k,
        }

        try:
            response = await self._client.post(
                f"{self._base_url}/rerank",
                json=payload,
                timeout=self._timeout,
            )
            response.raise_for_status()
        except httpx.TimeoutException as exc:
            raise RerankerError(f"reranker request timed out after {self._timeout}s") from exc
        except httpx.HTTPStatusError as exc:
            raise RerankerError(
                f"reranker service returned HTTP {exc.response.status_code}"
            ) from exc
        except httpx.RequestError as exc:
            raise RerankerError(f"reranker HTTP request failed: {exc}") from exc

        try:
            body = response.json()
        except Exception as exc:
            raise RerankerError(f"reranker response is not valid JSON: {exc}") from exc

        raw_results = body.get("results", [])
        if not isinstance(raw_results, list):
            raise RerankerError("reranker response missing 'results' list")

        ranked: list[RankedCandidate] = []
        for item in raw_results:
            try:
                ranked.append(
                    RankedCandidate(index=int(item["index"]), score=float(item["score"]))
                )
            except (KeyError, TypeError, ValueError) as exc:
                LOGGER.warning("skipping malformed reranker result item: %s", exc)

        # Sort descending by score in case the service does not guarantee order.
        ranked.sort(key=lambda r: r.score, reverse=True)
        return ranked[:effective_top_k]
