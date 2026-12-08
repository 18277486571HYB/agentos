"""历史 Chunk 的 ES 索引写入（事件 / Chunk / 摘要三类文档）。

为什么新建独立索引而不是改旧的事件索引：旧 ``agentos_events`` 的 mapping
以事件为粒度、文档 ID 为 ``{session_id}_{sequence}``；Chunk 需要不同的
文档结构（chunk_id、前后指针、字符偏移）与独立的版本化重建。设计上
ES 是检索投影、PG 是事实源，新建版本化索引 + 读别名可无停机切换。

文档类型：
- ``chunk``：超过 Chunk 阈值的长事件切分结果（带同事件内前后指针）；
- ``event``：未超过阈值的短事件（事件本身即检索单元）；
- ``summary``：CONTEXT_COMPACTED 摘要（不进 Event Chain，也不切分）。

幂等：文档 ID 由 ``chunk:{chunk_id}`` / ``event:{event_id}`` /
``summary:{event_id}`` 决定，重复索引整事件前先按 event_id 清理旧文档，
阈值或 chunker_version 变化时不会留下陈旧投影。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Any

from agentos.application.ports.embedding import (
    EmbeddingError,
    EmbeddingPort,
    UsageAwareEmbeddingPort,
)
from agentos.application.ports.event_indexer import EventIndexerError
from agentos.application.ports.usage import UsageRecorder
from agentos.domain.event import AgentEvent
from agentos.domain.event_chunk import EventChunk
from agentos.domain.event_content import extract_event_content
from agentos.domain.loop import UsageMetrics

LOGGER = logging.getLogger(__name__)

_SEARCH_ANALYZER_BY_INDEX_ANALYZER = {"ik_max_word": "ik_smart"}


@dataclass(frozen=True, slots=True)
class HistoryIndexItem:
    """批量历史索引的单条输入（事件 + 切分后的 Chunk 链 + 导航指针）。"""

    event: AgentEvent
    chunks: list[EventChunk] | None = None
    prev_event_id: uuid.UUID | None = None
    next_event_id: uuid.UUID | None = None


def _role_for_event(event_type: str) -> str:
    if event_type == "user_message":
        return "user"
    if event_type == "model_response":
        return "assistant"
    if event_type == "context_compacted":
        return "summary"
    return "tool"


class HistoryChunkIndexer:
    """把事件 / Chunk / 摘要写入版本化的历史检索索引。"""

    def __init__(
        self,
        es_client: Any,
        embedding_port: EmbeddingPort,
        *,
        write_index: str,
        embedding_dims: int,
        content_analyzer: str | None = None,
        usage_recorder: UsageRecorder | None = None,
        embedding_model: str | None = None,
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._index = write_index
        self._embedding_dims = embedding_dims
        self._content_analyzer = content_analyzer
        self._usage_recorder = usage_recorder
        self._embedding_model = embedding_model

    def _text_mapping(self) -> dict[str, Any]:
        mapping: dict[str, Any] = {"type": "text"}
        if not self._content_analyzer:
            return mapping
        mapping["analyzer"] = self._content_analyzer
        search_analyzer = _SEARCH_ANALYZER_BY_INDEX_ANALYZER.get(self._content_analyzer)
        if search_analyzer is not None:
            mapping["search_analyzer"] = search_analyzer
        return mapping

    def _vector_mapping(self) -> dict[str, Any]:
        return {
            "type": "dense_vector",
            "dims": self._embedding_dims,
            "index": True,
            "similarity": "cosine",
            "index_options": {"type": "hnsw", "m": 16, "ef_construction": 100},
        }

    async def ensure_index(self, *, read_alias: str, write_index: str) -> None:
        """创建或校验版本化索引，并把读别名指向写索引。"""
        if not read_alias.strip() or not write_index.strip():
            raise EventIndexerError("历史检索索引名和别名不能为空")
        mappings = {
            "properties": {
                "doc_type": {"type": "keyword"},
                "chunk_id": {"type": "keyword"},
                "event_id": {"type": "keyword"},
                "tenant_id": {"type": "keyword"},
                "session_id": {"type": "keyword"},
                "source_sequence": {"type": "long"},
                "event_type": {"type": "keyword"},
                "role": {"type": "keyword"},
                "chunk_index": {"type": "integer"},
                "prev_chunk_id": {"type": "keyword"},
                "next_chunk_id": {"type": "keyword"},
                "prev_event_id": {"type": "keyword"},
                "next_event_id": {"type": "keyword"},
                "start_offset": {"type": "integer"},
                "end_offset": {"type": "integer"},
                "content": self._text_mapping(),
                "content_hash": {"type": "keyword"},
                "chunker_version": {"type": "keyword"},
                "occurred_at": {"type": "date"},
                "content_vector": self._vector_mapping(),
            }
        }
        try:
            exists = await self._es.indices.exists(index=write_index)
            if not exists:
                await self._es.indices.create(index=write_index, mappings=mappings)
            aliases: dict[str, Any] = {}
            try:
                aliases = await self._es.indices.get_alias(name=read_alias)
            except Exception:
                aliases = {}
            actions: list[dict[str, Any]] = [
                {"remove": {"index": index_name, "alias": read_alias}} for index_name in aliases
            ]
            actions.append(
                {"add": {"index": write_index, "alias": read_alias, "is_write_index": True}}
            )
            if actions:
                await self._es.indices.update_aliases(actions=actions)
        except EventIndexerError:
            raise
        except Exception as exc:
            raise EventIndexerError(f"历史检索索引初始化失败：{exc}") from exc

    async def clear(self) -> None:
        """清空写索引（版本化重建的前置步骤）。"""
        try:
            await self._es.delete_by_query(
                index=self._index,
                body={"query": {"match_all": {}}},
                conflicts="proceed",
                refresh=True,
            )
        except Exception as exc:
            raise EventIndexerError(f"历史检索索引清理失败：{exc}") from exc

    async def index_event(
        self,
        event: AgentEvent,
        *,
        chunks: list[EventChunk] | None = None,
        prev_event_id: uuid.UUID | None = None,
        next_event_id: uuid.UUID | None = None,
        delete_existing: bool = True,
    ) -> None:
        """为单个事件写检索投影：长事件写 Chunk、短事件写 Event、摘要写 Summary。

        全量重建写空索引时传 delete_existing=False，省掉逐事件的清理查询。
        """
        if event.sequence is None:
            raise EventIndexerError(
                f"事件 {event.id} 尚未写入 EventStore（sequence 为 None），拒绝索引"
            )
        content = extract_event_content(event)
        if not content:
            return

        if delete_existing:
            await self._delete_event_docs(event.id)

        event_type = event.event_type.value
        if event_type == "context_compacted":
            vector = (await self._embed([content], event))[0]
            await self._write_one(
                f"summary:{event.id}",
                self._base_doc(event, "summary", content, vector),
            )
            return

        if event_type not in {"user_message", "model_response", "tool_result", "tool_error"}:
            return

        if chunks:
            vectors = await self._embed([chunk.content for chunk in chunks], event)
            documents: list[tuple[str, dict[str, Any]]] = []
            for chunk, vector in zip(chunks, vectors, strict=True):
                document = self._chunk_doc(
                    event,
                    chunk,
                    vector,
                    prev_event_id=prev_event_id,
                    next_event_id=next_event_id,
                )
                documents.append((f"chunk:{chunk.chunk_id}", document))
            await self._write_many(documents)
            return

        vector = (await self._embed([content], event))[0]
        document = self._base_doc(event, "event", content, vector)
        document["prev_event_id"] = str(prev_event_id) if prev_event_id else None
        document["next_event_id"] = str(next_event_id) if next_event_id else None
        await self._write_one(f"event:{event.id}", document)

    async def index_events_batch(
        self,
        items: list[HistoryIndexItem],
        *,
        delete_existing: bool = False,
    ) -> None:
        """微批写入多条事件的检索投影：合并为单次 embed_batch + 单次 ES bulk。

        正常首次消费传 ``delete_existing=False``，省掉逐事件 delete_by_query；
        仅在重试或重切分时开启清理，避免陈旧 Chunk 残留。
        """
        if not items:
            return
        pending_specs: list[tuple[str, HistoryIndexItem, EventChunk | None, str, str]] = []
        event_ids_to_delete: list[str] = []
        for item in items:
            event = item.event
            if event.sequence is None:
                raise EventIndexerError(
                    f"事件 {event.id} 尚未写入 EventStore（sequence 为 None），拒绝索引"
                )
            content = extract_event_content(event)
            if not content:
                continue
            event_type = event.event_type.value
            if event_type == "context_compacted":
                if delete_existing:
                    event_ids_to_delete.append(str(event.id))
                pending_specs.append((f"summary:{event.id}", item, None, "summary", content))
                continue
            if event_type not in {"user_message", "model_response", "tool_result", "tool_error"}:
                continue
            if delete_existing:
                event_ids_to_delete.append(str(event.id))
            if item.chunks:
                for chunk in item.chunks:
                    pending_specs.append(
                        (f"chunk:{chunk.chunk_id}", item, chunk, "chunk", chunk.content)
                    )
            else:
                pending_specs.append((f"event:{event.id}", item, None, "event", content))

        if not pending_specs:
            return

        if event_ids_to_delete:
            try:
                await self._es.delete_by_query(
                    index=self._index,
                    body={"query": {"terms": {"event_id": event_ids_to_delete}}},
                    conflicts="proceed",
                    refresh=False,
                )
            except Exception as exc:
                raise EventIndexerError(f"历史检索批量旧文档清理失败：{exc}") from exc

        texts = [spec[4] for spec in pending_specs]
        vectors = await self._embed(texts, pending_specs[0][1].event)
        documents: list[tuple[str, dict[str, Any]]] = []
        for (doc_id, item, spec_chunk, doc_type, content), vector in zip(
            pending_specs, vectors, strict=True
        ):
            if doc_type == "chunk" and spec_chunk is not None:
                doc = self._chunk_doc(
                    item.event,
                    spec_chunk,
                    vector,
                    prev_event_id=item.prev_event_id,
                    next_event_id=item.next_event_id,
                )
            elif doc_type == "event":
                doc = self._base_doc(item.event, "event", content, vector)
                doc["prev_event_id"] = str(item.prev_event_id) if item.prev_event_id else None
                doc["next_event_id"] = str(item.next_event_id) if item.next_event_id else None
            else:
                doc = self._base_doc(item.event, "summary", content, vector)
            documents.append((doc_id, doc))

        await self._write_many(documents)

    async def _delete_event_docs(self, event_id: uuid.UUID) -> None:
        """清理该事件的既有投影（event / chunk / summary 三类共用 event_id 字段）。"""
        try:
            await self._es.delete_by_query(
                index=self._index,
                body={"query": {"term": {"event_id": str(event_id)}}},
                conflicts="proceed",
                refresh=False,
            )
        except Exception as exc:
            raise EventIndexerError(f"历史检索旧文档清理失败：{exc}") from exc

    def _base_doc(
        self,
        event: AgentEvent,
        doc_type: str,
        content: str,
        vector: list[float] | None,
    ) -> dict[str, Any]:
        document: dict[str, Any] = {
            "doc_type": doc_type,
            "event_id": str(event.id),
            "tenant_id": event.tenant_id,
            "session_id": str(event.session_id),
            "source_sequence": event.sequence,
            "event_type": event.event_type.value,
            "role": _role_for_event(event.event_type.value),
            "start_offset": 0,
            "end_offset": len(content),
            "content": content,
            "occurred_at": event.occurred_at.isoformat(),
        }
        if vector is not None:
            document["content_vector"] = vector
        return document

    def _chunk_doc(
        self,
        event: AgentEvent,
        chunk: EventChunk,
        vector: list[float] | None,
        *,
        prev_event_id: uuid.UUID | None,
        next_event_id: uuid.UUID | None,
    ) -> dict[str, Any]:
        document: dict[str, Any] = {
            "doc_type": "chunk",
            "chunk_id": str(chunk.chunk_id),
            "event_id": str(event.id),
            "tenant_id": event.tenant_id,
            "session_id": str(event.session_id),
            "source_sequence": event.sequence,
            "event_type": event.event_type.value,
            "role": _role_for_event(event.event_type.value),
            "chunk_index": chunk.chunk_index,
            "prev_chunk_id": str(chunk.prev_chunk_id) if chunk.prev_chunk_id else None,
            "next_chunk_id": str(chunk.next_chunk_id) if chunk.next_chunk_id else None,
            "prev_event_id": str(prev_event_id) if prev_event_id else None,
            "next_event_id": str(next_event_id) if next_event_id else None,
            "start_offset": chunk.start_offset,
            "end_offset": chunk.end_offset,
            "content": chunk.content,
            "content_hash": chunk.content_hash,
            "chunker_version": chunk.chunker_version,
            "occurred_at": event.occurred_at.isoformat(),
        }
        if vector is not None:
            document["content_vector"] = vector
        return document

    async def _embed(self, contents: list[str], event: AgentEvent) -> list[list[float] | None]:
        """为文档正文生成向量；Embedding 不可用时返回 None 保留 BM25。"""
        try:
            if isinstance(self._embedding, UsageAwareEmbeddingPort):
                vectors, usage = await self._embedding.embed_batch_with_usage(contents)
                await self._record_usage(usage, event=event, count=len(contents))
            else:
                vectors = await self._embedding.embed_batch(contents)
        except EmbeddingError as exc:
            LOGGER.warning(
                "历史检索 Embedding 不可用，写入 content-only 文档保留 BM25：%s",
                exc,
            )
            return [None] * len(contents)
        result: list[list[float] | None] = list(vectors)
        for vector in result:
            if vector is not None and len(vector) != self._embedding_dims:
                raise EventIndexerError(
                    f"Embedding 维度不匹配：实际={len(vector)}，配置={self._embedding_dims}"
                )
        return result

    async def _write_one(self, doc_id: str, document: dict[str, Any]) -> None:
        try:
            await self._es.index(index=self._index, id=doc_id, document=document)
        except Exception as exc:
            raise EventIndexerError(f"历史检索文档写入失败：{exc}") from exc

    async def _write_many(self, documents: list[tuple[str, dict[str, Any]]]) -> None:
        operations: list[dict[str, Any]] = []
        for doc_id, document in documents:
            operations.append({"index": {"_index": self._index, "_id": doc_id}})
            operations.append(document)
        try:
            response = await self._es.bulk(operations=operations)
        except Exception as exc:
            raise EventIndexerError(f"历史检索批量写入失败：{exc}") from exc
        errors = [item for item in response.get("items", []) if "error" in item.get("index", {})]
        if errors:
            raise EventIndexerError(f"历史检索批量写入部分失败，{len(errors)} 条记录错误")

    async def _record_usage(
        self,
        usage: UsageMetrics | None,
        *,
        event: AgentEvent,
        count: int,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,
                tenant_id=event.tenant_id,
                agent_id="history-indexer",
                session_id=event.session_id,
                task_id=event.task_id,
                model_id=self._embedding_model,
                correlation_id=f"embedding:history:{event.id}",
                metadata={"document_count": count},
            )
        except Exception:
            LOGGER.warning("历史检索 embedding 用量落账失败", exc_info=True)
