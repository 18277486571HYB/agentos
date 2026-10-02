"""ElasticsearchContextRetriever: vector + BM25 hybrid search with RRF + reranking.

Rules:
- Query vector generated via EmbeddingPort; no direct SDK dependency.
- Reranking via RerankerPort; degrades gracefully to RRF order on failure.
- Only retrieves events with sequence <= max_sequence (pre-compaction window).
- Returns results sorted by sequence ascending for ContextEngine to splice in order.
- max_sequence=0 returns empty list immediately without hitting ES.
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from agentos.application.ports.context_retriever import ContextRetrieverError
from agentos.application.ports.embedding import EmbeddingError, EmbeddingPort
from agentos.application.ports.reranker import RerankerError, RerankerPort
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
    1. Embed query via EmbeddingPort.
    2. Send a single ES query using the RRF retriever (knn branch + standard/BM25 branch).
    3. Collect up to _RECALL_SIZE candidates with their content text.
    4. Rerank via RerankerPort; degrade to RRF order on RerankerError.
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
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._reranker = reranker_port
        self._pg_store = pg_event_store
        self._index = index_name
        self._recall_size = recall_size

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[AgentEvent]:
        """Return at most top_k events most relevant to query, sorted by sequence."""
        if max_sequence <= 0:
            return []

        # 1. Embed query
        try:
            query_vector = await self._embedding.embed(query)
        except EmbeddingError as exc:
            raise ContextRetrieverError(f"query embedding failed: {exc}") from exc

        # 2. ES hybrid query: knn + BM25 merged with RRF
        shared_filters = [
            {"term": {"session_id": str(session_id)}},
            {"term": {"tenant_id": tenant_id}},
            {"range": {"sequence": {"lte": max_sequence}}},
        ]
        es_query = {
            "retriever": {
                "rrf": {
                    "retrievers": [
                        {
                            "knn": {
                                "field": "content_vector",
                                "query_vector": query_vector,
                                "num_candidates": self._recall_size,
                                "filter": shared_filters,
                            }
                        },
                        {
                            "standard": {
                                "query": {
                                    "bool": {
                                        "must": {"match": {"content": query}},
                                        "filter": shared_filters,
                                    }
                                }
                            }
                        },
                    ],
                    "rank_window_size": self._recall_size,
                }
            },
            "size": self._recall_size,
            "_source": [
                "event_id",
                "session_id",
                "tenant_id",
                "sequence",
                "event_type",
                "step_index",
                "correlation_id",
                "occurred_at",
                "content",
            ],
        }

        try:
            resp = await self._es.search(index=self._index, body=es_query)
        except Exception as exc:
            raise ContextRetrieverError(f"ES search failed: {exc}") from exc

        hits = resp.get("hits", {}).get("hits", [])
        if not hits:
            return []

        # 3. Parse candidates; keep (event, content) pairs for reranking
        candidates: list[tuple[AgentEvent, str]] = []
        for hit in hits:
            event = _hit_to_event(hit)
            if event is not None:
                content = hit.get("_source", {}).get("content", "")
                candidates.append((event, content))

        if not candidates:
            return []

        # 4. Rerank; degrade gracefully to RRF order on failure
        candidate_texts = [text for _, text in candidates]
        try:
            ranked = await self._reranker.rerank(query, candidate_texts, top_k=top_k)
            top_events = [candidates[r.index][0] for r in ranked]
        except RerankerError as exc:
            LOGGER.warning("reranker failed, falling back to RRF order: %s", exc)
            top_events = [event for event, _ in candidates[:top_k]]

        # 5. Hydrate full payload from PG
        top_events = await self._hydrate_from_pg(
            events=top_events,
            session_id=session_id,
            tenant_id=tenant_id,
        )

        # 6. Sort by sequence so ContextEngine receives events in chronological order
        top_events.sort(key=lambda e: e.sequence or 0)
        return top_events

    async def _hydrate_from_pg(
        self,
        events: list[AgentEvent],
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> list[AgentEvent]:
        """Load full AgentEvent records from PG for the matched sequences.

        Loads only the window from min_sequence-1 onward to avoid a full scan.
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
