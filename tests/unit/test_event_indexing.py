from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.ports.embedding import EmbeddingError
from agentos.application.ports.event_index_message import EventIndexMessage
from agentos.application.ports.event_indexer import EventIndexerError
from agentos.domain.event import AgentEvent, EventType
from agentos.infrastructure.elasticsearch.event_indexer import ElasticsearchEventIndexer
from agentos.worker.event_index_consumer import EventIndexConsumer
from agentos.worker.event_index_handler import EventIndexHandler, EventIndexPermanentError

SESSION_ID = uuid.uuid4()


def _event(
    event_type: EventType = EventType.USER_MESSAGE,
    *,
    sequence: int | None = 1,
    tenant_id: str = "tenant-a",
) -> AgentEvent:
    event = AgentEvent.create(
        tenant_id=tenant_id,
        session_id=SESSION_ID,
        event_type=event_type,
        payload={"content": "hello"},
    )
    return event.with_sequence(sequence) if sequence is not None else event


class _EventRepository:
    def __init__(self, event: AgentEvent | None) -> None:
        self.event = event
        self.calls: list[tuple[uuid.UUID, str]] = []

    async def get_by_id(self, event_id: uuid.UUID, tenant_id: str) -> AgentEvent | None:
        self.calls.append((event_id, tenant_id))
        if self.event and self.event.id == event_id and self.event.tenant_id == tenant_id:
            return self.event
        return None


class _UnitOfWork:
    def __init__(self, events: _EventRepository) -> None:
        self.events = events

    async def __aenter__(self) -> _UnitOfWork:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None


class _Indexer:
    def __init__(self, error: Exception | None = None) -> None:
        self.events: list[AgentEvent] = []
        self.error = error

    async def index(self, event: AgentEvent) -> None:
        if self.error is not None:
            raise self.error
        self.events.append(event)


class _ConsumerHandler:
    def __init__(self, error: Exception | None = None) -> None:
        self.messages: list[EventIndexMessage] = []
        self.error = error

    async def handle(self, message: EventIndexMessage) -> None:
        if self.error is not None:
            raise self.error
        self.messages.append(message)


class _Message:
    def __init__(self, body: bytes, headers: dict[str, Any] | None = None) -> None:
        self.body = body
        self.headers = headers or {}
        self.acked = False
        self.nacked: list[bool] = []

    async def ack(self) -> None:
        self.acked = True

    async def nack(self, *, requeue: bool) -> None:
        self.nacked.append(requeue)


class _Exchange:
    def __init__(self) -> None:
        self.published: list[Any] = []

    async def publish(self, message: Any, *, routing_key: str, **kwargs: Any) -> bool:
        assert kwargs["mandatory"] is True
        assert kwargs["timeout"] > 0
        self.published.append((message, routing_key))
        return True


class _AioPika:
    class DeliveryMode:
        PERSISTENT = 2

    class Message:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs


class _Embedding:
    async def embed(self, text: str) -> list[float]:
        return [0.1, 0.2]

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        return [[0.1, 0.2] for _ in texts]


class _UnavailableEmbedding(_Embedding):
    async def embed(self, text: str) -> list[float]:
        raise EmbeddingError("embedding provider unavailable")

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        raise EmbeddingError("embedding provider unavailable")


class _EsClient:
    def __init__(self) -> None:
        self.index_calls: list[dict[str, Any]] = []
        self.bulk_calls: list[dict[str, Any]] = []

    async def index(self, **kwargs: Any) -> None:
        self.index_calls.append(kwargs)

    async def bulk(self, **kwargs: Any) -> dict[str, Any]:
        self.bulk_calls.append(kwargs)
        return {"items": [{"index": {}}]}


class _Indices:
    def __init__(self, exists: bool = False, mapping_dims: int = 2) -> None:
        self.exists_result = exists
        self.mapping_dims = mapping_dims
        self.created: list[dict[str, Any]] = []
        self.alias_updates: list[list[dict[str, Any]]] = []

    async def exists(self, *, index: str) -> bool:
        return self.exists_result

    async def create(self, **kwargs: Any) -> None:
        self.created.append(kwargs)

    async def get_mapping(self, *, index: str) -> dict[str, Any]:
        return {
            index: {"mappings": {"properties": {"content_vector": {"dims": self.mapping_dims}}}}
        }

    async def get_alias(self, *, name: str) -> dict[str, Any]:
        return {}

    async def update_aliases(self, *, actions: list[dict[str, Any]]) -> None:
        self.alias_updates.append(actions)


@pytest.mark.asyncio
async def test_event_index_message_round_trip_has_stable_idempotency_key() -> None:
    event = _event()
    message = EventIndexMessage.from_event(event)
    restored = EventIndexMessage.from_bytes(message.to_bytes())

    assert restored.event_id == event.id
    assert restored.tenant_id == event.tenant_id
    assert restored.idempotency_key == f"index-event:{event.id}"


@pytest.mark.parametrize(
    ("event_type", "sequence"),
    [(EventType.TASK_CREATED, 1), (EventType.USER_MESSAGE, None)],
)
def test_event_index_message_rejects_non_indexable_or_unpersisted_events(
    event_type: EventType,
    sequence: int | None,
) -> None:
    with pytest.raises(ValueError):
        EventIndexMessage.from_event(_event(event_type, sequence=sequence))


@pytest.mark.asyncio
async def test_event_index_handler_reloads_event_before_indexing() -> None:
    event = _event()
    repository = _EventRepository(event)
    indexer = _Indexer()
    handler = EventIndexHandler(lambda: _UnitOfWork(repository), indexer)

    await handler.handle(EventIndexMessage.from_event(event))

    assert repository.calls == [(event.id, event.tenant_id)]
    assert indexer.events == [event]


@pytest.mark.asyncio
async def test_event_index_handler_marks_missing_event_permanent() -> None:
    event = _event()
    repository = _EventRepository(None)
    handler = EventIndexHandler(lambda: _UnitOfWork(repository), _Indexer())

    with pytest.raises(EventIndexPermanentError):
        await handler.handle(EventIndexMessage.from_event(event))


@pytest.mark.asyncio
async def test_event_index_consumer_acks_only_after_success() -> None:
    event = _event()
    message = _Message(EventIndexMessage.from_event(event).to_bytes())
    exchange = _Exchange()
    handler = _ConsumerHandler()
    consumer = EventIndexConsumer(url="amqp://test", handler=handler)  # type: ignore[arg-type]

    await consumer._dispatch(message, exchange, _AioPika)

    assert message.acked is True
    assert message.nacked == []
    assert handler.messages == [EventIndexMessage.from_bytes(message.body)]


@pytest.mark.asyncio
async def test_event_index_consumer_publishes_retry_before_ack() -> None:
    event = _event()
    message = _Message(EventIndexMessage.from_event(event).to_bytes())
    exchange = _Exchange()
    handler = _ConsumerHandler(error=RuntimeError("ES unavailable"))
    consumer = EventIndexConsumer(url="amqp://test", handler=handler)  # type: ignore[arg-type]

    await consumer._dispatch(message, exchange, _AioPika)

    assert message.acked is True
    assert message.nacked == []
    assert len(exchange.published) == 1
    retry_message, routing_key = exchange.published[0]
    assert routing_key == "agentos.events.index"
    assert retry_message.kwargs["headers"]["x-agentos-index-retry"] == 1


@pytest.mark.asyncio
async def test_event_index_consumer_moves_exhausted_retry_to_dlq() -> None:
    event = _event()
    message = _Message(
        EventIndexMessage.from_event(event).to_bytes(),
        headers={"x-agentos-index-retry": 3},
    )
    exchange = _Exchange()
    handler = _ConsumerHandler(error=RuntimeError("ES unavailable"))
    consumer = EventIndexConsumer(url="amqp://test", handler=handler, max_retries=3)  # type: ignore[arg-type]

    await consumer._dispatch(message, exchange, _AioPika)

    assert message.acked is False
    assert message.nacked == [False]
    assert exchange.published == []


@pytest.mark.asyncio
async def test_event_indexer_writes_vector_and_idempotent_document_id() -> None:
    es = _EsClient()
    indexer = ElasticsearchEventIndexer(es, _Embedding(), embedding_dims=2)
    event = _event()

    await indexer.index(event)

    assert es.index_calls[0]["id"] == f"{event.session_id}_{event.sequence}"
    assert es.index_calls[0]["document"]["content_vector"] == [0.1, 0.2]
    assert es.index_calls[0]["document"]["role"] == "user"


@pytest.mark.asyncio
async def test_event_indexer_writes_content_only_when_embedding_is_unavailable() -> None:
    es = _EsClient()
    indexer = ElasticsearchEventIndexer(es, _UnavailableEmbedding(), embedding_dims=2)
    event = _event()

    await indexer.index(event)

    document = es.index_calls[0]["document"]
    assert es.index_calls[0]["id"] == f"{event.session_id}_{event.sequence}"
    assert document["content"] == "hello"
    assert "content_vector" not in document


@pytest.mark.asyncio
async def test_event_indexer_batch_writes_content_only_when_embedding_is_unavailable() -> None:
    es = _EsClient()
    indexer = ElasticsearchEventIndexer(es, _UnavailableEmbedding(), embedding_dims=2)
    events = [_event(sequence=1), _event(sequence=2)]

    await indexer.index_batch(events)

    operations = es.bulk_calls[0]["operations"]
    documents = [operations[1], operations[3]]
    assert [document["content"] for document in documents] == ["hello", "hello"]
    assert all("content_vector" not in document for document in documents)

    class _WrongEmbedding(_Embedding):
        async def embed(self, text: str) -> list[float]:
            return [0.1]

    indexer = ElasticsearchEventIndexer(_EsClient(), _WrongEmbedding(), embedding_dims=2)

    with pytest.raises(EventIndexerError, match="维度不匹配"):
        await indexer.index(_event())


@pytest.mark.asyncio
async def test_event_index_consumer_dispatch_batch_isolates_failures() -> None:
    """微批派发：单条永久错误进 DLQ，同批其余消息照常合并处理并 ACK。"""

    class _BatchHandler:
        def __init__(self) -> None:
            self.batches: list[list[EventIndexMessage]] = []

        async def handle(self, message: EventIndexMessage) -> None:
            self.batches.append([message])

        async def handle_batch(
            self,
            messages: list[EventIndexMessage],
            *,
            delete_existing: bool = False,
        ) -> tuple[list[int], dict[int, Exception]]:
            del delete_existing
            self.batches.append(messages)
            # 模拟第 0 条永久失败，第 1 条成功。
            return [1], {0: EventIndexPermanentError("missing")}

    e1 = _event(sequence=1)
    e2 = _event(sequence=2)
    m1 = _Message(EventIndexMessage.from_event(e1).to_bytes())
    m2 = _Message(EventIndexMessage.from_event(e2).to_bytes())
    handler = _BatchHandler()
    consumer = EventIndexConsumer(
        url="amqp://test",
        handler=handler,  # type: ignore[arg-type]
        concurrency=4,
        batch_size=8,
        batch_flush_ms=50,
    )

    await consumer._dispatch_batch([m1, m2], _Exchange(), _AioPika)

    assert len(handler.batches) == 1
    assert len(handler.batches[0]) == 2
    assert m1.acked is False
    assert m1.nacked == [False]
    assert m2.acked is True
    assert m2.nacked == []
