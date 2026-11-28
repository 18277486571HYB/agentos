"""ElasticsearchContextRetriever: vector + BM25 hybrid search with RRF + reranking.

Rules:
- Query vector generated via EmbeddingPort when available; BM25-only fallback when unavailable.
- Reranking via RerankerPort; degrades gracefully to RRF/BM25 order on failure.
- Only retrieves events with sequence <= max_sequence (pre-compaction window).
- Returns results sorted by sequence ascending for ContextEngine to splice in order.
- max_sequence=0 returns empty list immediately without hitting ES.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from agentos.application.ports.context_retriever import ContextRetrieverError
from agentos.application.ports.embedding import (
    EmbeddingError,
    EmbeddingPort,
    UsageAwareEmbeddingPort,
)
from agentos.application.ports.reranker import (
    RerankerError,
    RerankerPort,
    UsageAwareRerankerPort,
)
from agentos.application.ports.usage import UsageRecorder
from agentos.domain.event import AgentEvent, EventType

LOGGER = logging.getLogger(__name__)

_INDEX_NAME = "agentos_events"

# Initial recall size per branch before reranking trims to top_k.
_RECALL_SIZE = 50


def _parse_dt(value: str) -> datetime:
    try:
        return datetime.fromisoformat(value)
    except Exception:
        return datetime.now(UTC)


def _hit_to_event(hit: dict[str, Any]) -> AgentEvent | None:
    """Convert an ES hit into a lightweight AgentEvent (payload filled in later from PG)."""
    src = hit.get("_source", {})
    try:
        return AgentEvent(
            id=uuid.UUID(src["event_id"]),
            tenant_id=src["tenant_id"],
            session_id=uuid.UUID(src["session_id"]),
            task_id=None,
            event_type=EventType(src["event_type"]),
            payload={},
            schema_version=1,
            sequence=int(src["sequence"]),
            step_index=src.get("step_index"),
            correlation_id=src.get("correlation_id"),
            occurred_at=_parse_dt(src.get("occurred_at", "")),
        )
    except Exception:
        return None


class ElasticsearchContextRetriever:
    """Hybrid ES retriever: knn + BM25 + built-in RRF score fusion + rerank.

    Retrieval pipeline:
    1. Try to embed the query; use BM25-only when Embedding is unavailable.
    2. Send an ES query using RRF (knn + standard/BM25) or standard/BM25 alone.
    3. Collect up to _RECALL_SIZE candidates with their content text.
    4. Rerank via RerankerPort; degrade to ES order on RerankerError.
    5. Hydrate the top_k winners from PG to restore full payload.
    6. Return sorted by sequence ascending.

    es_client: elasticsearch.AsyncElasticsearch, injected by DI container.
    pg_event_store: EventStore port, used only to hydrate payload for matched events.
    """

    def __init__(
        self,
        es_client: Any,
        embedding_port: EmbeddingPort,
        reranker_port: RerankerPort,
        pg_event_store: Any,
        index_name: str = _INDEX_NAME,
        recall_size: int = _RECALL_SIZE,
        usage_recorder: UsageRecorder | None = None,
        embedding_model: str | None = None,
        reranker_model: str | None = None,
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._reranker = reranker_port
        self._pg_store = pg_event_store
        self._index = index_name
        self._recall_size = recall_size
        self._usage_recorder = usage_recorder
        self._embedding_model = embedding_model
        self._reranker_model = reranker_model

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[AgentEvent]:
        """检索当前会话的相关事件，并从 PostgreSQL 回填完整事件内容。

        ``max_sequence`` 防止召回本轮尚未发生的未来事件；检索范围覆盖摘要
        之前的完整历史，摘要不作为历史检索边界。Embedding 不可用时降级为
        BM25，向量检索失败时同样降级为 BM25，重排失败时使用检索器原始顺序。
        """
        if max_sequence <= 0 or top_k <= 0:
            return []

        # 1. Build the best available retrieval query. Embedding is optional:
        #    BM25 still provides useful keyword retrieval when the provider is down.
        query_vector: list[float] | None = None
        try:
            if isinstance(self._embedding, UsageAwareEmbeddingPort):
                query_vector, embedding_usage = await self._embedding.embed_with_usage(query)
                await self._record_usage(
                    embedding_usage,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    model_id=self._embedding_model,
                    correlation_id=f"embedding:query:{session_id}:{max_sequence}",
                )
            else:
                query_vector = await self._embedding.embed(query)
        except EmbeddingError as exc:
            LOGGER.warning(
                "Embedding unavailable, falling back to BM25-only retrieval: %s",
                exc,
            )

        shared_filters = [
            {"term": {"session_id": str(session_id)}},
            {"term": {"tenant_id": tenant_id}},
            {"range": {"sequence": {"lte": max_sequence}}},
        ]

        source_fields = [
            "event_id",
            "session_id",
            "tenant_id",
            "sequence",
            "event_type",
            "step_index",
            "correlation_id",
            "occurred_at",
            "content",
        ]

        bm25_query = {
            "query": {
                "bool": {
                    "must": {
                        "match": {
                            "content": query,
                        }
                    },
                    "filter": shared_filters,
                }
            },
            "size": self._recall_size,
            "_source": source_fields,
        }



        # 2. Retrieve candidates using BM25 and HNSW independently.
        #    Python performs RRF fusion; no ES RRF retriever is required.
        if query_vector is None:
            try:
                resp = await self._es.search(
                    index=self._index,
                    body=bm25_query,
                )
                hits = resp.get("hits", {}).get("hits", [])
            except Exception as exc:
                raise ContextRetrieverError(
                    f"BM25 search failed: {exc}"
                ) from exc

        else:
            try:
                knn_query = {
                    "knn": {
                        "field": "content_vector",
                        "query_vector": query_vector,
                        "k": self._recall_size,
                        "num_candidates": max(self._recall_size * 4, 100),
                        "filter": shared_filters,
                    },
                    "size": self._recall_size,
                    "_source": source_fields,
                }
                bm25_resp, knn_resp = await asyncio.gather(
                    self._es.search(
                        index=self._index,
                        body=bm25_query,
                    ),
                    self._es.search(
                        index=self._index,
                        body=knn_query,
                    ),
                    return_exceptions=True,
                )

                # BM25 is the fallback retrieval path.
                if isinstance(bm25_resp, asyncio.CancelledError):
                    raise bm25_resp
                if isinstance(knn_resp, asyncio.CancelledError):
                    raise knn_resp
                if isinstance(bm25_resp, Exception):
                    if isinstance(knn_resp, Exception):
                        raise ContextRetrieverError(
                            f"BM25 and KNN search failed: "
                            f"BM25={bm25_resp}; KNN={knn_resp}"
                        )

                    LOGGER.warning(
                        "BM25 search failed, using KNN-only retrieval: %s",
                        bm25_resp,
                    )
                    hits = knn_resp.get("hits", {}).get("hits", [])

                elif isinstance(knn_resp, Exception):
                    LOGGER.warning(
                        "KNN search failed, falling back to BM25-only retrieval: %s",
                        knn_resp,
                    )
                    hits = bm25_resp.get("hits", {}).get("hits", [])

                else:
                    bm25_hits = bm25_resp.get("hits", {}).get("hits", [])
                    knn_hits = knn_resp.get("hits", {}).get("hits", [])

                    # Python RRF fusion.
                    hits = self._rrf_fusion(
                        bm25_hits=bm25_hits,
                        knn_hits=knn_hits,
                    )[:self._recall_size]

            except ContextRetrieverError:
                raise
            except Exception as exc:
                raise ContextRetrieverError(
                    f"ES search failed: {exc}"
                ) from exc

        if not hits:
            return []

        # 3. Parse candidates; keep (event, content) pairs for reranking.
        candidates: list[tuple[AgentEvent, str]] = []

        for hit in hits:
            event = _hit_to_event(hit)
            if event is not None:
                content = hit.get("_source", {}).get("content", "")
                candidates.append((event, content))

        if not candidates:
            return []

        # 4. Rerank; degrade gracefully to retrieval order on failure.
        candidate_texts = [content for _, content in candidates]
        top_events: list[AgentEvent] = []

        try:
            if isinstance(self._reranker, UsageAwareRerankerPort):
                ranked, rerank_usage = await self._reranker.rerank_with_usage(
                    query,
                    candidate_texts,
                    top_k=top_k,
                )
                await self._record_usage(
                    rerank_usage,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    model_id=self._reranker_model,
                    correlation_id=f"rerank:{session_id}:{max_sequence}",
                )
            else:
                ranked = await self._reranker.rerank(
                    query,
                    candidate_texts,
                    top_k=top_k,
                )

            seen_indices: set[int] = set()

            for result in ranked:
                index = result.index

                if not isinstance(index, int) or isinstance(index, bool):
                    continue

                if index < 0 or index >= len(candidates):
                    continue

                if index in seen_indices:
                    continue

                seen_indices.add(index)
                top_events.append(candidates[index][0])

                if len(top_events) >= top_k:
                    break

        except RerankerError as exc:
            LOGGER.warning(
                "Reranker failed, falling back to retrieval order: %s",
                exc,
            )
            top_events = [
                event for event, _ in candidates[:top_k]
            ]

        # 5. Hydrate full payload from PG.
        top_events = await self._hydrate_from_pg(
            events=top_events,
            session_id=session_id,
            tenant_id=tenant_id,
        )

        # 6. Sort by sequence so ContextEngine receives events in chronological order.
        top_events.sort(key=lambda event: event.sequence or 0)

        return top_events


    def _rrf_fusion(
        self,
        *,
        bm25_hits: list[dict],
        knn_hits: list[dict],
        rank_constant: int = 60,
    ) -> list[dict]:
        """Merge BM25 and KNN results using Reciprocal Rank Fusion."""
        scores: dict[str, float] = {}
        hit_map: dict[str, dict] = {}

        for result_hits in (bm25_hits, knn_hits):
            for rank, hit in enumerate(result_hits, start=1):
                source = hit.get("_source", {})
                event_id = source.get("event_id")

                if not event_id:
                    continue

                scores[event_id] = scores.get(event_id, 0.0) + (
                    1.0 / (rank_constant + rank)
                )

                # Keep the first hit as the representative document.
                hit_map.setdefault(event_id, hit)

        ranked_event_ids = sorted(
            scores,
            key=lambda event_id: scores[event_id],
            reverse=True,
        )

        return [
            hit_map[event_id]
            for event_id in ranked_event_ids
        ]


    async def _record_usage(
        self,
        usage: object,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        model_id: str | None,
        correlation_id: str,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,  # type: ignore[arg-type]
                tenant_id=tenant_id,
                agent_id="context-retriever",
                session_id=session_id,
                model_id=model_id,
                correlation_id=correlation_id,
            )
        except Exception:
            LOGGER.warning("上下文检索用量落账失败", exc_info=True)

    async def _hydrate_from_pg(
        self,
        events: list[AgentEvent],
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> list[AgentEvent]:
        """Load full AgentEvent records from PG for the matched sequences.

        Loads the matched events from PostgreSQL and hydrates their full payloads.
        Falls back to the ES-only (payload-empty) record when PG is missing an entry.
        """
        if not events:
            return []

        target_seqs = {e.sequence for e in events if e.sequence is not None}
        if not target_seqs:
            return events

        min_seq = min(target_seqs)
        pg_events = await self._pg_store.load_session_events(
            session_id,
            tenant_id,
            after_sequence=min_seq - 1,
        )
        pg_map = {e.sequence: e for e in pg_events if e.sequence in target_seqs}

        return [pg_map.get(e.sequence, e) for e in events]
