"""ElasticsearchEventIndexer：将 AgentEvent 索引到 ES，供混合检索使用。

规则：
- 只在 PG commit 之后被调用，允许与 PG 存在短暂不一致。
- 生成 embedding 通过 EmbeddingPort 注入，不直接持有模型 SDK。
- 只索引 INDEXABLE_EVENT_TYPES 中的事件类型，其余静默跳过。
- event.sequence 必须已赋值（已由 EventStore 写入），否则拒绝索引。
"""

from __future__ import annotations

import logging
from typing import Any

from agentos.application.ports.embedding import EmbeddingPort, EmbeddingError
from agentos.application.ports.event_indexer import EventIndexerError, INDEXABLE_EVENT_TYPES
from agentos.domain.event import AgentEvent

LOGGER = logging.getLogger(__name__)

# ES 索引名，生产环境可通过配置覆盖
_INDEX_NAME = "agentos_events"


def _event_to_content(event: AgentEvent) -> str:
    """从事件 payload 中提取可检索的纯文本内容。"""
    payload = event.payload
    etype = event.event_type.value
    if etype == "user_message":
        return str(payload.get("content", ""))
    if etype == "model_response":
        return str(payload.get("content", ""))
    if etype == "tool_result":
        tool_name = payload.get("tool_name", "")
        output = payload.get("output", "")
        return f"[tool:{tool_name}] {output}"
    if etype == "tool_error":
        tool_name = payload.get("tool_name", "")
        error = payload.get("error", "")
        return f"[tool_error:{tool_name}] {error}"
    return ""


def _build_doc(event: AgentEvent, vector: list[float]) -> dict[str, Any]:
    """构造 ES 文档体。"""
    return {
        "event_id": str(event.id),
        "session_id": str(event.session_id),
        "tenant_id": event.tenant_id,
        "sequence": event.sequence,
        "event_type": event.event_type.value,
        "step_index": event.step_index,
        "correlation_id": event.correlation_id,
        "occurred_at": event.occurred_at.isoformat(),
        # BM25 全文检索字段
        "content": _event_to_content(event),
        # 向量检索字段
        "content_vector": vector,
    }


class ElasticsearchEventIndexer:
    """使用 elasticsearch-py 异步客户端将事件写入 ES 索引。

    es_client 应为 elasticsearch.AsyncElasticsearch 实例，
    由 DI 容器在启动时注入，此类不负责连接管理。
    """

    def __init__(
        self,
        es_client: Any,  # elasticsearch.AsyncElasticsearch
        embedding_port: EmbeddingPort,
        index_name: str = _INDEX_NAME,
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._index = index_name

    async def index(self, event: AgentEvent) -> None:
        """为单条事件建立搜索索引。sequence 未赋值时拒绝写入。"""
        if event.sequence is None:
            raise EventIndexerError(
                f"事件 {event.id} 尚未写入 EventStore（sequence 为 None），拒绝索引"
            )
        if event.event_type.value not in INDEXABLE_EVENT_TYPES:
            return  # 非检索类型，静默跳过

        content = _event_to_content(event)
        if not content:
            return  # 内容为空，无需索引

        try:
            vector = await self._embedding.embed(content)
        except EmbeddingError as exc:
            raise EventIndexerError(f"生成 embedding 失败：{exc}") from exc

        doc = _build_doc(event, vector)
        doc_id = f"{event.session_id}_{event.sequence}"
        try:
            await self._es.index(index=self._index, id=doc_id, document=doc)
        except Exception as exc:
            raise EventIndexerError(f"ES 写入失败：{exc}") from exc

        LOGGER.debug(
            "事件已索引到 ES",
            extra={
                "doc_id": doc_id,
                "event_type": event.event_type.value,
                "sequence": event.sequence,
            },
        )

    async def index_batch(self, events: list[AgentEvent]) -> None:
        """批量索引，使用 ES bulk API 减少往返次数。"""
        indexable = [
            e for e in events
            if e.sequence is not None
            and e.event_type.value in INDEXABLE_EVENT_TYPES
            and _event_to_content(e)
        ]
        if not indexable:
            return

        contents = [_event_to_content(e) for e in indexable]
        try:
            vectors = await self._embedding.embed_batch(contents)
        except EmbeddingError as exc:
            raise EventIndexerError(f"批量生成 embedding 失败：{exc}") from exc

        operations: list[dict[str, Any]] = []
        for event, vector in zip(indexable, vectors):
            doc_id = f"{event.session_id}_{event.sequence}"
            operations.append({"index": {"_index": self._index, "_id": doc_id}})
            operations.append(_build_doc(event, vector))

        try:
            resp = await self._es.bulk(operations=operations)
        except Exception as exc:
            raise EventIndexerError(f"ES bulk 写入失败：{exc}") from exc

        errors = [item for item in resp.get("items", []) if "error" in item.get("index", {})]
        if errors:
            raise EventIndexerError(f"ES bulk 部分失败，{len(errors)} 条记录写入错误")
