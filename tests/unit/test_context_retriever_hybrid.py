from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.ports.embedding import EmbeddingError
from agentos.application.ports.reranker import RankedCandidate
from agentos.domain.event import AgentEvent, EventType
from agentos.infrastructure.elasticsearch.context_retriever import ElasticsearchContextRetriever

SESSION_ID = uuid.uuid4()


def _event(sequence: int, content: str) -> AgentEvent:
    return AgentEvent.create(
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        event_type=EventType.USER_MESSAGE,
        payload={"content": content},
    ).with_sequence(sequence)


class _Embedding:
    def __init__(self) -> None:
        self.queries: list[str] = []

    async def embed(self, text: str) -> list[float]:
        self.queries.append(text)
        return [0.1, 0.2]


class _UnavailableEmbedding:
    async def embed(self, text: str) -> list[float]:
        raise EmbeddingError("embedding provider unavailable")


class _Reranker:
    async def rerank(
        self,
        query: str,
        candidates: list[str],
        *,
        top_k: int,
    ) -> list[RankedCandidate]:
        return [RankedCandidate(index=1, score=2.0), RankedCandidate(index=0, score=1.0)]


class _EsClient:
    def __init__(self, hits: list[dict[str, Any]]) -> None:
        self.hits = hits
        self.search_body: dict[str, Any] | None = None

    async def search(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        self.search_body = body
        return {"hits": {"hits": self.hits}}


class _PgStore:
    def __init__(self, events: list[AgentEvent]) -> None:
        self.events = events
        self.calls: list[tuple[uuid.UUID, str, int | None]] = []

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        self.calls.append((session_id, tenant_id, after_sequence))
        return self.events


def _hit(event: AgentEvent, content: str) -> dict[str, Any]:
    return {
        "_source": {
            "event_id": str(event.id),
            "session_id": str(event.session_id),
            "tenant_id": event.tenant_id,
            "sequence": event.sequence,
            "event_type": event.event_type.value,
            "occurred_at": event.occurred_at.isoformat(),
            "content": content,
        }
    }


@pytest.mark.asyncio
async def test_retriever_filters_tenant_session_and_sequence_before_hydrating() -> None:
    first = _event(1, "first")
    second = _event(2, "second")
    embedding = _Embedding()
    es = _EsClient([_hit(second, "second"), _hit(first, "first")])
    pg = _PgStore([first, second])
    retriever = ElasticsearchContextRetriever(
        es_client=es,
        embedding_port=embedding,
        reranker_port=_Reranker(),
        pg_event_store=pg,
        index_name="agentos_events",
    )

    events = await retriever.retrieve(
        query="semantic question",
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        max_sequence=2,
        top_k=2,
    )

    assert embedding.queries == ["semantic question"]
    assert [event.sequence for event in events] == [1, 2]
    assert pg.calls == [(SESSION_ID, "tenant-a", 0)]
    assert es.search_body is not None
    filters = es.search_body["retriever"]["rrf"]["retrievers"][0]["knn"]["filter"]
    assert {
        filter_item["term"]["tenant_id"]
        for filter_item in filters
        if "term" in filter_item and "tenant_id" in filter_item["term"]
    } == {"tenant-a"}
    assert {
        filter_item["term"]["session_id"]
        for filter_item in filters
        if "term" in filter_item and "session_id" in filter_item["term"]
    } == {str(SESSION_ID)}
    assert {
        filter_item["range"]["sequence"]["lte"] for filter_item in filters if "range" in filter_item
    } == {2}


@pytest.mark.asyncio
async def test_retriever_falls_back_to_bm25_when_embedding_is_unavailable() -> None:
    first = _event(1, "first keyword")
    second = _event(2, "second keyword")
    es = _EsClient([_hit(second, "second keyword"), _hit(first, "first keyword")])
    pg = _PgStore([first, second])
    retriever = ElasticsearchContextRetriever(
        es_client=es,
        embedding_port=_UnavailableEmbedding(),
        reranker_port=_Reranker(),
        pg_event_store=pg,
    )

    events = await retriever.retrieve(
        query="keyword",
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        max_sequence=2,
        top_k=2,
    )

    assert [event.sequence for event in events] == [1, 2]
    assert es.search_body is not None
    assert "retriever" not in es.search_body
    assert es.search_body["query"] == {
        "bool": {
            "must": {"match": {"content": "keyword"}},
            "filter": [
                {"term": {"session_id": str(SESSION_ID)}},
                {"term": {"tenant_id": "tenant-a"}},
                {"range": {"sequence": {"lte": 2}}},
            ],
        }
    }

    embedding = _Embedding()
    es = _EsClient([])
    pg = _PgStore([])
    retriever = ElasticsearchContextRetriever(
        es_client=es,
        embedding_port=embedding,
        reranker_port=_Reranker(),
        pg_event_store=pg,
    )

    events = await retriever.retrieve(
        query="ignored",
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        max_sequence=0,
        top_k=10,
    )

    assert events == []
    assert embedding.queries == []
    assert es.search_body is None
