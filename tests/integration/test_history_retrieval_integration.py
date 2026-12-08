"""历史检索改造的真实基础设施集成测试（PostgreSQL + Elasticsearch）。

前置：
- ``AGENTOS_TEST_POSTGRES_DSN``：真实 PostgreSQL（conftest 为每个测试创建隔离 schema，
  并在其中执行 scripts/schema.sql，含 0026/0027 的两张新表）。
- ``AGENTOS_TEST_ES_URL``：真实 Elasticsearch（每个测试使用 UUID 命名的临时索引，
  结束后删除）。

测试不调用模型：Embedding 用可控桩实现（BM25 路径抛 EmbeddingError，
kNN 路径返回固定维度向量），其余全部走真实 PG / ES。
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest
import pytest_asyncio

from agentos.application.ports.embedding import EmbeddingError
from agentos.application.ports.history_search import HistorySearchError
from agentos.domain.chunking import ChunkingConfig, chunk_event
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.session import Session
from agentos.infrastructure.elasticsearch.history_chain_reader import HistoryChainReader
from agentos.infrastructure.elasticsearch.history_chunk_index import HistoryChunkIndexer
from agentos.infrastructure.elasticsearch.history_chunk_searcher import (
    ElasticsearchHistoryChunkSearcher,
)
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.worker.event_index_handler import EventIndexHandler
from agentos.worker.event_index_message import EventIndexMessage

_EMBEDDING_DIMS = 8
_TENANT = "tenant-hist"


class _Bm25OnlyEmbedding:
    """模拟 Embedding 不可用：索引写 content-only 文档，检索降级纯 BM25。"""

    async def embed(self, text: str) -> list[float]:
        raise EmbeddingError("test: embedding disabled")

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        raise EmbeddingError("test: embedding disabled")


class _FixedEmbedding:
    """确定性向量：同文本同向量，供 kNN 路径使用。"""

    async def embed(self, text: str) -> list[float]:
        base = float(len(text) % 7 + 1)
        return [base / _EMBEDDING_DIMS] * _EMBEDDING_DIMS

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        return [await self.embed(text) for text in texts]


async def _seed_session(pool: asyncpg.Pool, tenant_id: str) -> Session:
    session = Session.create(tenant_id=tenant_id, config={}, user_id="test-user")
    uow = PostgresUnitOfWork(pool)
    with tenant_scope(tenant_id):
        async with uow as active:
            await active.sessions.save(session)
            await active.commit()
    return session


def _event(
    session: Session,
    sequence: int,
    event_type: EventType,
    payload: dict[str, Any],
    *,
    task_id: uuid.UUID | None = None,
) -> AgentEvent:
    return AgentEvent.create(
        tenant_id=session.tenant_id,
        session_id=session.id,
        task_id=task_id,
        event_type=event_type,
        payload=payload,
    ).with_sequence(sequence)


def _long_tool_output(marker: str) -> str:
    return (
        marker
        + "\n\n"
        + "\n\n".join(f"第{i}段：任务租约与执行租约的职责边界说明。" * 20 for i in range(12))
    )


@pytest_asyncio.fixture
async def es_env() -> tuple[Any, str, str]:
    url = os.environ.get("AGENTOS_TEST_ES_URL")
    if not url:
        pytest.skip("未设置 AGENTOS_TEST_ES_URL")
    from elasticsearch import AsyncElasticsearch

    suffix = uuid.uuid4().hex[:12]
    client = AsyncElasticsearch(hosts=[url])
    write_index = f"agentos_histtest_{suffix}"
    alias = f"agentos_histtest_alias_{suffix}"
    try:
        await client.indices.delete(index=write_index, ignore=[404])
        yield client, write_index, alias
    finally:
        await client.indices.delete(index=write_index, ignore=[404])
        await client.close()


@pytest_asyncio.fixture
async def indexer(
    es_env: tuple[Any, str, str],
) -> HistoryChunkIndexer:
    client, write_index, alias = es_env
    chunk_indexer = HistoryChunkIndexer(
        es_client=client,
        embedding_port=_Bm25OnlyEmbedding(),  # type: ignore[arg-type]
        write_index=write_index,
        embedding_dims=_EMBEDDING_DIMS,
        content_analyzer="ik_max_word",
    )
    await chunk_indexer.ensure_index(read_alias=alias, write_index=write_index)
    return chunk_indexer


@pytest.mark.asyncio
async def test_navigation_chain_skips_derived_events(postgres_pool: asyncpg.Pool) -> None:
    session = await _seed_session(postgres_pool, _TENANT)
    events = [
        _event(session, 1, EventType.USER_MESSAGE, {"content": "问题一"}),
        _event(session, 2, EventType.USAGE_RECORDED, {"total_tokens": 10}),
        _event(session, 3, EventType.MODEL_RESPONSE, {"content": "回答一"}),
        _event(session, 4, EventType.CONTEXT_COMPACTED, {"summary": "摘要"}),
        _event(session, 5, EventType.USER_MESSAGE, {"content": "问题二"}),
    ]
    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            for event in events:
                await active.events.append(event)
            await active.commit()

        async with uow as active:
            node1 = await active.event_navigation.get_node(
                tenant_id=_TENANT, session_id=session.id, event_id=events[0].id
            )
            node3 = await active.event_navigation.get_node(
                tenant_id=_TENANT, session_id=session.id, event_id=events[2].id
            )
            node5 = await active.event_navigation.get_node(
                tenant_id=_TENANT, session_id=session.id, event_id=events[4].id
            )
            derived = await active.event_navigation.get_node(
                tenant_id=_TENANT, session_id=session.id, event_id=events[1].id
            )
            walk = await active.event_navigation.walk(
                tenant_id=_TENANT,
                session_id=session.id,
                anchor_event_id=events[0].id,
                direction="next",
                steps=10,
            )

    assert node1 is not None and node1.next_event_id == events[2].id
    assert node3 is not None
    assert node3.prev_event_id == events[0].id
    assert node3.next_event_id == events[4].id
    assert node5 is not None and node5.prev_event_id == events[2].id
    assert node5.next_event_id is None
    assert derived is None
    assert [node.sequence for node in walk] == [3, 5]


@pytest.mark.asyncio
async def test_chunk_persistence_is_idempotent_and_chained(postgres_pool: asyncpg.Pool) -> None:
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(
        session,
        1,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("锚点：重叠 60，上限 700")},
    )
    config = ChunkingConfig()
    chunks = chunk_event(event, config)
    assert len(chunks) >= 2

    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=event.id,
                chunks=chunks,
            )
            await active.commit()
        # 重复投递：同一事件整事件替换，行数不增长。
        async with uow as active:
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=event.id,
                chunks=chunks,
            )
            await active.commit()
        async with uow as active:
            rows = await active.event_chunks.list_by_event(
                tenant_id=_TENANT, source_event_id=event.id
            )
            walked = await active.event_chunks.walk(
                tenant_id=_TENANT,
                session_id=session.id,
                anchor_chunk_id=chunks[0].chunk_id,
                direction="next",
                steps=len(chunks) + 5,
            )

    assert len(rows) == len(chunks)
    assert [row.chunk_index for row in rows] == list(range(len(chunks)))
    assert rows[0].chunk_id == chunks[0].chunk_id
    assert rows[0].next_chunk_id == rows[1].chunk_id
    assert rows[1].prev_chunk_id == rows[0].chunk_id
    assert [row.chunk_index for row in walked] == list(range(1, len(chunks)))
    # 正文与原始内容偏移一致。
    source = rows[0].content
    assert rows[0].content_hash == chunks[0].content_hash
    assert source.startswith("[tool:ops.list_events] ")


@pytest.mark.asyncio
async def test_chunk_documents_are_indexed_with_chain_pointers(
    postgres_pool: asyncpg.Pool,
    indexer: HistoryChunkIndexer,
    es_env: tuple[Any, str, str],
) -> None:
    client, write_index, _ = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(
        session,
        7,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("租约与围栏")},
    )
    chunks = chunk_event(event, ChunkingConfig())
    await indexer.index_event(event, chunks=chunks, prev_event_id=None, next_event_id=None)
    await indexer.index_event(event, chunks=chunks, prev_event_id=None, next_event_id=None)

    await client.indices.refresh(index=write_index)
    response = await client.search(
        index=write_index,
        body={"query": {"term": {"event_id": str(event.id)}}, "size": 50},
    )
    hits = response["hits"]["hits"]
    assert len(hits) == len(chunks)  # 重复索引不产生重复文档
    sources = sorted((hit["_source"] for hit in hits), key=lambda src: src["chunk_index"])
    assert sources[0]["doc_type"] == "chunk"
    assert sources[0]["next_chunk_id"] == str(chunks[1].chunk_id)
    assert sources[1]["prev_chunk_id"] == str(chunks[0].chunk_id)
    assert sources[0]["source_sequence"] == 7


@pytest.mark.asyncio
async def test_short_event_and_summary_use_separate_document_types(
    postgres_pool: asyncpg.Pool,
    indexer: HistoryChunkIndexer,
    es_env: tuple[Any, str, str],
) -> None:
    client, write_index, _ = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    short = _event(session, 1, EventType.USER_MESSAGE, {"content": "短问题"})
    summary = _event(session, 2, EventType.CONTEXT_COMPACTED, {"summary": "压缩摘要正文"})
    await indexer.index_event(short)
    await indexer.index_event(summary)
    await client.indices.refresh(index=write_index)

    event_doc = await client.get(index=write_index, id=f"event:{short.id}")
    summary_doc = await client.get(index=write_index, id=f"summary:{summary.id}")
    assert event_doc["_source"]["doc_type"] == "event"
    assert summary_doc["_source"]["doc_type"] == "summary"
    assert summary_doc["_source"]["content"] == "压缩摘要正文"


@pytest.mark.asyncio
async def test_search_hits_relevant_chunk_and_fails_loudly_without_es(
    postgres_pool: asyncpg.Pool,
    indexer: HistoryChunkIndexer,
    es_env: tuple[Any, str, str],
) -> None:
    client, write_index, alias = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    target = _event(
        session,
        3,
        EventType.TOOL_RESULT,
        {
            "tool_name": "ops.list_events",
            "output": _long_tool_output("唯一标记：ZEBRA-9931 的围栏令牌"),
        },
    )
    noise = _event(session, 4, EventType.USER_MESSAGE, {"content": "完全无关的闲聊内容"})
    await indexer.index_event(target, chunks=chunk_event(target, ChunkingConfig()))
    await indexer.index_event(noise)
    await client.indices.refresh(index=write_index)

    searcher = ElasticsearchHistoryChunkSearcher(
        es_client=client,
        embedding_port=_Bm25OnlyEmbedding(),  # type: ignore[arg-type]
        index_name=alias,
        max_tokens=10_000,
    )
    hits = await searcher.search(
        query="ZEBRA-9931 围栏令牌",
        session_id=session.id,
        tenant_id=_TENANT,
        max_sequence=10,
        top_k=5,
    )
    assert hits
    assert any("ZEBRA-9931" in hit.content for hit in hits)
    assert all(hit.session_id == session.id for hit in hits)

    # ES 完全不可达时必须显式失败，而不是返回「没有历史」。
    from elasticsearch import AsyncElasticsearch

    broken = AsyncElasticsearch(hosts=["http://127.0.0.1:1"], request_timeout=0.2)
    broken_searcher = ElasticsearchHistoryChunkSearcher(
        es_client=broken,
        embedding_port=_Bm25OnlyEmbedding(),  # type: ignore[arg-type]
        index_name=alias,
        max_tokens=10_000,
    )
    try:
        with pytest.raises(HistorySearchError):
            await broken_searcher.search(
                query="任意",
                session_id=session.id,
                tenant_id=_TENANT,
                max_sequence=10,
                top_k=5,
            )
    finally:
        await broken.close()


@pytest.mark.asyncio
async def test_get_chain_uses_es_then_pg_fallback(
    postgres_pool: asyncpg.Pool,
    indexer: HistoryChunkIndexer,
    es_env: tuple[Any, str, str],
) -> None:
    client, write_index, alias = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(
        session,
        2,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("链式读取")},
    )
    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            # 先写事实源与导航节点：长事件在 ES 侧没有 event 文档，
            # event 链必须能由 PG 兜底找回锚点。
            persisted = await active.events.append(event)
            await active.commit()
    chunks = chunk_event(persisted, ChunkingConfig())
    with tenant_scope(_TENANT):
        async with uow as active:
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=persisted.id,
                chunks=chunks,
            )
            await active.commit()
    await indexer.index_event(persisted, chunks=chunks)
    await client.indices.refresh(index=write_index)

    reader = HistoryChainReader(
        es_client=client,
        index_name=alias,
        uow_factory=lambda: PostgresUnitOfWork(postgres_pool),
        max_tokens=10_000,
    )
    chunk_chain = await reader.get_chain(
        chain_type="chunk",
        anchor_id=chunks[1].chunk_id,
        direction="both",
        steps=20,
        tenant_id=_TENANT,
        session_id=session.id,
    )
    assert chunk_chain.fallback_used is False
    assert [node.chunk_index for node in chunk_chain.nodes] == list(range(len(chunks)))
    assert all(node.event_id == persisted.id for node in chunk_chain.nodes)

    # 长事件在 ES 里没有 event 文档：必须走一次 PG 兜底。
    event_chain = await reader.get_chain(
        chain_type="event",
        anchor_id=persisted.id,
        direction="both",
        steps=2,
        tenant_id=_TENANT,
        session_id=session.id,
    )
    assert event_chain.fallback_used is True
    assert event_chain.anchor is not None
    assert event_chain.anchor.event_id == persisted.id

    # 跨租户锚点：拒绝读取，不泄漏内容。
    foreign = await reader.get_chain(
        chain_type="chunk",
        anchor_id=chunks[0].chunk_id,
        direction="both",
        steps=2,
        tenant_id="tenant-other",
        session_id=session.id,
    )
    assert foreign.anchor is None
    assert foreign.nodes == []


@pytest.mark.asyncio
async def test_rls_hides_navigation_and_chunks_from_other_tenants(
    postgres_pool: asyncpg.Pool,
) -> None:
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(session, 1, EventType.USER_MESSAGE, {"content": "租户隔离"})
    long_event = _event(
        session,
        2,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("隔离")},
    )
    chunks = chunk_event(long_event, ChunkingConfig())
    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            await active.events.append(event)
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=long_event.id,
                chunks=chunks,
            )
            await active.commit()

    async with postgres_pool.acquire() as conn:
        try:
            await conn.execute("CREATE ROLE agentos_app NOLOGIN")
        except asyncpg.DuplicateObjectError:
            pass
    async with postgres_pool.acquire() as conn:
        schema = await conn.fetchval("SELECT current_schema()")
        await conn.execute(f"GRANT USAGE ON SCHEMA {schema} TO agentos_app")
        await conn.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO agentos_app")
        await conn.execute("SET ROLE agentos_app")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-other', true)")
                nav_rows = await conn.fetch("SELECT event_id FROM agent_event_navigation")
                chunk_rows = await conn.fetch("SELECT chunk_id FROM agent_event_chunks")
                assert nav_rows == []
                assert chunk_rows == []
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', $1, true)", _TENANT)
                assert len(await conn.fetch("SELECT event_id FROM agent_event_navigation")) == 1
                assert len(await conn.fetch("SELECT chunk_id FROM agent_event_chunks")) == len(
                    chunks
                )
        finally:
            await conn.execute("RESET ROLE")


class _RecordingEventIndexer:
    """记录旧事件索引器收到的调用；不触达外部依赖。"""

    def __init__(self) -> None:
        self.events: list[AgentEvent] = []

    async def index(self, event: AgentEvent) -> None:
        self.events.append(event)

    async def index_batch(self, events: list[AgentEvent]) -> None:
        self.events.extend(events)


@pytest.mark.asyncio
async def test_event_index_handler_writes_pg_chunks_before_es(
    postgres_pool: asyncpg.Pool,
    indexer: HistoryChunkIndexer,
    es_env: tuple[Any, str, str],
) -> None:
    """消费一条长事件：先落 PG Chunk，再写两份 ES 投影。"""
    from agentos.worker.event_index_handler import EventIndexHandler
    from agentos.worker.event_index_message import EventIndexMessage

    client, write_index, _ = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(
        session,
        1,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("处理器链路")},
    )
    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            persisted = await active.events.append(event)
            await active.commit()

    legacy = _RecordingEventIndexer()
    handler = EventIndexHandler(
        uow_factory=lambda: PostgresUnitOfWork(postgres_pool),
        indexer=legacy,  # type: ignore[arg-type]
        chunking=ChunkingConfig(),
        history_indexer=indexer,
    )
    await handler.handle(
        EventIndexMessage(event_id=persisted.id, tenant_id=_TENANT, created_at=None)
    )

    # PG：Chunk 已持久化，且带 Event Chain 指针（单节点时为 None）。
    with tenant_scope(_TENANT):
        async with uow as active:
            rows = await active.event_chunks.list_by_event(
                tenant_id=_TENANT, source_event_id=persisted.id
            )
    assert len(rows) >= 2

    # ES：旧索引与历史索引都收到该事件。
    assert [item.id for item in legacy.events] == [persisted.id]
    await client.indices.refresh(index=write_index)
    response = await client.search(
        index=write_index, body={"query": {"term": {"event_id": str(persisted.id)}}, "size": 50}
    )
    assert len(response["hits"]["hits"]) == len(rows)


@pytest.mark.asyncio
async def test_chunker_version_change_replaces_old_chunks(postgres_pool: asyncpg.Pool) -> None:
    """切分口径变化后，同一事件整事件替换，不残留旧版本的 Chunk。"""
    session = await _seed_session(postgres_pool, _TENANT)
    event = _event(
        session,
        1,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.list_events", "output": _long_tool_output("版本切换")},
    )
    first = chunk_event(event, ChunkingConfig())
    second = chunk_event(event, ChunkingConfig(size_tokens=300))
    assert first[0].chunker_version != second[0].chunker_version

    uow = PostgresUnitOfWork(postgres_pool)
    with tenant_scope(_TENANT):
        async with uow as active:
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=event.id,
                chunks=first,
            )
            await active.commit()
        async with uow as active:
            await active.event_chunks.replace_for_event(
                tenant_id=_TENANT,
                session_id=session.id,
                source_event_id=event.id,
                chunks=second,
            )
            await active.commit()
        async with uow as active:
            rows = await active.event_chunks.list_by_event(
                tenant_id=_TENANT, source_event_id=event.id
            )

    assert {row.chunker_version for row in rows} == {second[0].chunker_version}
    assert [row.chunk_id for row in rows] == [chunk.chunk_id for chunk in second]


@pytest.mark.asyncio
async def test_batch_indexing_skips_legacy_and_pg_tail_fallback_eliminates_lag(
    postgres_pool: asyncpg.Pool,
    es_env: tuple[Any, str, str],
) -> None:
    """验证微批索引跳过旧双写，且 ES 未追平时 history.search 靠 PG 尾部兜底立即可查。"""
    client, write_index, alias = es_env
    session = await _seed_session(postgres_pool, _TENANT)
    uow = PostgresUnitOfWork(postgres_pool)

    # 1. 先写两条事件，通过 handle_batch（legacy_index_enabled=False）批量索引到 ES。
    e1 = _event(session, 1, EventType.USER_MESSAGE, {"content": "第一轮讨论端口配置"})
    e2 = _event(
        session,
        2,
        EventType.TOOL_RESULT,
        {"tool_name": "ops.read", "output": "历史端口 7001 已确认"},
    )
    with tenant_scope(_TENANT):
        async with uow as active:
            p1 = await active.events.append(e1)
            p2 = await active.events.append(e2)
            await active.commit()

    chunk_indexer = HistoryChunkIndexer(
        es_client=client,
        embedding_port=_FixedEmbedding(),  # type: ignore[arg-type]
        write_index=write_index,
        embedding_dims=_EMBEDDING_DIMS,
        content_analyzer="ik_max_word",
    )
    await chunk_indexer.ensure_index(read_alias=alias, write_index=write_index)

    legacy = _RecordingEventIndexer()
    handler = EventIndexHandler(
        uow_factory=lambda: PostgresUnitOfWork(postgres_pool),
        indexer=legacy,  # type: ignore[arg-type]
        chunking=ChunkingConfig(),
        history_indexer=chunk_indexer,
        legacy_index_enabled=False,
    )
    succeeded, failed = await handler.handle_batch(
        [
            EventIndexMessage(event_id=p1.id, tenant_id=_TENANT, created_at=None),
            EventIndexMessage(event_id=p2.id, tenant_id=_TENANT, created_at=None),
        ]
    )
    assert succeeded == [0, 1]
    assert failed == {}
    assert legacy.events == []
    await client.indices.refresh(index=write_index)

    # 2. 新写第 3 条事件到 PG，但刻意不推给 ES（模拟 60 路高并发下索引队列排队中）。
    e3 = _event(
        session,
        3,
        EventType.TOOL_RESULT,
        {"tool_name": "document.read_text", "output": "新附件编号 DOC-88421 金额 9980 元"},
    )
    with tenant_scope(_TENANT):
        async with uow as active:
            p3 = await active.events.append(e3)
            await active.commit()

    searcher = ElasticsearchHistoryChunkSearcher(
        es_client=client,
        embedding_port=_FixedEmbedding(),  # type: ignore[arg-type]
        index_name=alias,
        uow_factory=lambda: PostgresUnitOfWork(postgres_pool),
        tail_fallback_limit=40,
    )
    hits = await searcher.search(
        query="DOC-88421",
        session_id=session.id,
        tenant_id=_TENANT,
        max_sequence=100,
        top_k=5,
    )
    assert any(h.event_id == p3.id and "DOC-88421" in h.content for h in hits)
