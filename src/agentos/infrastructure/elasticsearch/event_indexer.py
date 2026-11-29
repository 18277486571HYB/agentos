"""ElasticsearchEventIndexer：将 AgentEvent 索引到 ES，供混合检索使用。

规则：
- 只在 PG commit 之后被调用，允许与 PG 存在短暂不一致。
- 生成 embedding 通过 EmbeddingPort 注入，不直接持有模型 SDK；Embedding 不可用时保留文本索引。
- 只索引 INDEXABLE_EVENT_TYPES 中的事件类型，其余静默跳过。
- event.sequence 必须已赋值（已由 EventStore 写入），否则拒绝索引。
"""

from __future__ import annotations

import logging
from typing import Any

from agentos.application.ports.embedding import (
    EmbeddingError,
    EmbeddingPort,
    UsageAwareEmbeddingPort,
)
from agentos.application.ports.event_indexer import (
    INDEXABLE_EVENT_TYPES,
    EventIndexerError,
    EventIndexerUnavailableError,
)
from agentos.application.ports.usage import UsageRecorder
from agentos.domain.event import AgentEvent
from agentos.domain.loop import UsageMetrics

LOGGER = logging.getLogger(__name__)

# ES 索引名，生产环境可通过配置覆盖
_INDEX_NAME = "agentos_events"

# 建索引与查询用不同粒度：建索引取最大切分提高召回，查询取粗粒度减少噪声。
# 这是 IK 的推荐组合；其它分析器只声明 analyzer，不猜查询侧策略。
_SEARCH_ANALYZER_BY_INDEX_ANALYZER = {"ik_max_word": "ik_smart"}


def _event_to_content(event: AgentEvent) -> str:
    """从事件 payload 中提取可检索文本；无文本的生命周期事件保留结构化投影。"""
    payload = event.payload
    etype = event.event_type.value
    if etype == "context_compacted":
        return str(payload.get("summary", ""))
    if etype in {"user_message", "model_response"}:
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


def _event_role(event: AgentEvent) -> str:
    """返回 ES 文档中的标准消息角色。"""
    if event.event_type.value == "user_message":
        return "user"
    if event.event_type.value == "model_response":
        return "assistant"
    return "tool"


def _build_doc(event: AgentEvent, vector: list[float] | None) -> dict[str, Any]:
    """构造 ES 文档体；Embedding 不可用时保留文本字段供 BM25 检索。"""
    document: dict[str, Any] = {
        "event_id": str(event.id),
        "session_id": str(event.session_id),
        "tenant_id": event.tenant_id,
        "sequence": event.sequence,
        "task_id": str(event.task_id) if event.task_id is not None else None,
        "event_type": event.event_type.value,
        "schema_version": event.schema_version,
        "role": _event_role(event),
        "step_index": event.step_index,
        "correlation_id": event.correlation_id,
        "occurred_at": event.occurred_at.isoformat(),
        "payload": event.payload,
        # BM25 全文检索字段
        "content": _event_to_content(event),
    }
    if vector is not None:
        # 向量检索字段；content-only 文档省略该字段即可使用 BM25。
        document["content_vector"] = vector
    return document


def _mapping_index_type(
    mapping_response: dict[str, Any],
    index_name: str,
) -> str | None:
    index_mapping = mapping_response.get(index_name, {})
    mappings = index_mapping.get("mappings", {})
    properties = mappings.get("properties", {})
    vector_mapping = properties.get("content_vector", {})
    index_options = vector_mapping.get("index_options", {})

    if isinstance(index_options, dict):
        return index_options.get("type")

    return None


def _mapping_content_analyzer(
    mapping_response: dict[str, Any],
    index_name: str,
) -> str | None:
    """从 ES mapping 响应读取 content 字段的建索引分析器；未显式声明时为 None。"""
    index_mapping = mapping_response.get(index_name)
    if not isinstance(index_mapping, dict):
        index_mapping = next(iter(mapping_response.values()), {})
    mappings = index_mapping.get("mappings", {}) if isinstance(index_mapping, dict) else {}
    properties = mappings.get("properties", {}) if isinstance(mappings, dict) else {}
    content_mapping = properties.get("content", {}) if isinstance(properties, dict) else {}
    analyzer = content_mapping.get("analyzer") if isinstance(content_mapping, dict) else None
    return analyzer if isinstance(analyzer, str) else None


def _mapping_dims(mapping_response: dict[str, Any], index_name: str) -> int | None:
    """从 ES mapping 响应读取 dense_vector 维度。"""
    index_mapping = mapping_response.get(index_name)
    if not isinstance(index_mapping, dict):
        index_mapping = next(iter(mapping_response.values()), {})
    mappings = index_mapping.get("mappings", {}) if isinstance(index_mapping, dict) else {}
    properties = mappings.get("properties", {}) if isinstance(mappings, dict) else {}
    vector_mapping = properties.get("content_vector", {}) if isinstance(properties, dict) else {}
    dims = vector_mapping.get("dims") if isinstance(vector_mapping, dict) else None
    try:
        return int(dims) if dims is not None else None
    except (TypeError, ValueError):
        return None


class ElasticsearchEventIndexer:
    """使用 elasticsearch-py 异步客户端将事件文本和可用向量写入 ES。

    es_client 应为 elasticsearch.AsyncElasticsearch 实例，
    由 DI 容器在启动时注入，此类不负责连接管理。
    """

    def __init__(
        self,
        es_client: Any,  # elasticsearch.AsyncElasticsearch
        embedding_port: EmbeddingPort,
        index_name: str = _INDEX_NAME,
        embedding_dims: int | None = None,
        usage_recorder: UsageRecorder | None = None,
        embedding_model: str | None = None,
        content_analyzer: str | None = None,
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._index = index_name
        self._embedding_dims = embedding_dims
        self._usage_recorder = usage_recorder
        self._embedding_model = embedding_model
        self._content_analyzer = content_analyzer

    def _content_mapping(self) -> dict[str, Any]:
        """content 字段 mapping：分析器由配置决定，未配置时沿用 ES 默认。"""
        mapping: dict[str, Any] = {"type": "text"}
        if not self._content_analyzer:
            return mapping
        mapping["analyzer"] = self._content_analyzer
        search_analyzer = _SEARCH_ANALYZER_BY_INDEX_ANALYZER.get(self._content_analyzer)
        if search_analyzer is not None:
            mapping["search_analyzer"] = search_analyzer
        return mapping

    async def ensure_index(
        self,
        *,
        read_alias: str,
        write_index: str,
    ) -> None:
        """创建或校验版本化索引，并把读写别名指向写索引。"""
        if self._embedding_dims is None:
            raise EventIndexerError("ES 索引初始化需要配置 embedding_dims")
        if not write_index.strip() or not read_alias.strip():
            raise EventIndexerError("ES 索引名和别名不能为空")

        mappings = {
            "properties": {
                "event_id": {"type": "keyword"},
                "tenant_id": {"type": "keyword"},
                "session_id": {"type": "keyword"},
                "sequence": {"type": "long"},
                "task_id": {"type": "keyword"},
                "event_type": {"type": "keyword"},
                "schema_version": {"type": "integer"},
                "role": {"type": "keyword"},
                "step_index": {"type": "integer"},
                "correlation_id": {"type": "keyword"},
                "content": self._content_mapping(),
                "content_vector": {
                    "type": "dense_vector",
                    "dims": self._embedding_dims,
                    "index": True,
                    "similarity": "cosine",
                    "index_options": {
                        "type": "hnsw",
                        "m": 16,
                        "ef_construction": 100,
                    },
                },
                "occurred_at": {"type": "date"},
                "payload": {"type": "object", "enabled": True},
            }
        }
        try:
            exists = await self._es.indices.exists(index=write_index)
            if not exists:
                await self._es.indices.create(index=write_index, mappings=mappings)
            else:
                mapping_response = await self._es.indices.get_mapping(index=write_index)
                actual_dims = _mapping_dims(mapping_response, write_index)
                if actual_dims != self._embedding_dims:
                    raise EventIndexerError(
                        f"ES 向量维度不匹配：mapping={actual_dims}，配置={self._embedding_dims}"
                    )
                actual_type = _mapping_index_type(
                    mapping_response,
                    write_index,
                )
                if actual_type != "hnsw":
                    raise EventIndexerError(
                        f"ES 向量索引算法不匹配："
                        f"实际={actual_type}，要求=hnsw；"
                        "请创建新的版本化索引并迁移数据"
                    )
                if self._content_analyzer:
                    actual_analyzer = _mapping_content_analyzer(
                        mapping_response,
                        write_index,
                    )
                    if actual_analyzer != self._content_analyzer:
                        raise EventIndexerError(
                            f"ES 正文分析器不匹配：实际={actual_analyzer}，"
                            f"配置={self._content_analyzer}；"
                            "分析器无法原地修改，请创建新的版本化索引并迁移数据"
                        )

            aliases = {}
            try:
                aliases = await self._es.indices.get_alias(name=read_alias)
            except Exception:
                aliases = {}
            actions = [
                {"remove": {"index": index_name, "alias": read_alias}} for index_name in aliases
            ]
            if not any(index_name == write_index for index_name in aliases):
                actions.append(
                    {
                        "add": {
                            "index": write_index,
                            "alias": read_alias,
                            "is_write_index": True,
                        }
                    }
                )
            elif actions:
                actions.append(
                    {
                        "add": {
                            "index": write_index,
                            "alias": read_alias,
                            "is_write_index": True,
                        }
                    }
                )
            if actions:
                await self._es.indices.update_aliases(actions=actions)
        except EventIndexerError:
            raise
        except Exception as exc:
            raise EventIndexerError(f"ES 索引初始化失败：{exc}") from exc

    async def validate_embedding_dimensions(
        self,
        probe_text: str = "agentos embedding dimension probe",
    ) -> None:
        """调用真实 Embedding 服务，确认返回维度与配置一致。"""
        if self._embedding_dims is None:
            raise EventIndexerError("未配置 embedding_dims，无法校验向量维度")
        try:
            vector = await self._embedding.embed(probe_text)
        except EmbeddingError as exc:
            raise EventIndexerUnavailableError(f"Embedding 维度探测依赖不可用：{exc}") from exc
        if len(vector) != self._embedding_dims:
            raise EventIndexerError(
                f"Embedding 实际维度不匹配：实际={len(vector)}，配置={self._embedding_dims}"
            )

    async def index(self, event: AgentEvent) -> None:
        """为单条事件建立搜索索引。sequence 未赋值时拒绝写入。"""
        if event.sequence is None:
            raise EventIndexerError(
                f"事件 {event.id} 尚未写入 EventStore（sequence 为 None），拒绝索引"
            )
        if event.event_type.value not in INDEXABLE_EVENT_TYPES:
            return  # 非检索类型，静默跳过

        content = _event_to_content(event)
        vector: list[float] | None = None
        if content:
            try:
                if isinstance(self._embedding, UsageAwareEmbeddingPort):
                    vector, usage = await self._embedding.embed_with_usage(content)
                    await self._record_usage(
                        usage,
                        event=event,
                        correlation_id=f"embedding:event:{event.id}",
                    )
                else:
                    vector = await self._embedding.embed(content)
            except EmbeddingError as exc:
                LOGGER.warning(
                    "事件 %s 的 Embedding 不可用，写入 content-only 文档以保留 BM25 检索：%s",
                    event.id,
                    exc,
                )
        if (
            vector is not None
            and self._embedding_dims is not None
            and len(vector) != self._embedding_dims
        ):
            raise EventIndexerError(
                f"Embedding 维度不匹配：实际={len(vector)}，配置={self._embedding_dims}"
            )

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
            e
            for e in events
            if e.sequence is not None
            and e.event_type.value in INDEXABLE_EVENT_TYPES
            and _event_to_content(e)
        ]
        if not indexable:
            return

        contents = [_event_to_content(e) for e in indexable]
        vectors: list[list[float] | None]
        try:
            if isinstance(self._embedding, UsageAwareEmbeddingPort):
                embedded_vectors, usage = await self._embedding.embed_batch_with_usage(contents)
                first = indexable[0]
                await self._record_usage(
                    usage,
                    event=first,
                    correlation_id=f"embedding:batch:{first.id}:{len(indexable)}",
                    metadata={"event_count": len(indexable)},
                )
            else:
                embedded_vectors = await self._embedding.embed_batch(contents)
            vectors = list(embedded_vectors)
        except EmbeddingError as exc:
            LOGGER.warning(
                "批量事件的 Embedding 不可用，写入 %d 条 content-only 文档以保留 BM25 检索：%s",
                len(indexable),
                exc,
            )
            vectors = [None] * len(indexable)

        operations: list[dict[str, Any]] = []
        for event, vector in zip(indexable, vectors, strict=True):
            if (
                vector is not None
                and self._embedding_dims is not None
                and len(vector) != self._embedding_dims
            ):
                raise EventIndexerError(
                    f"Embedding 维度不匹配：实际={len(vector)}，配置={self._embedding_dims}"
                )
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

    async def _record_usage(
        self,
        usage: UsageMetrics | None,
        *,
        event: AgentEvent,
        correlation_id: str,
        metadata: dict[str, object] | None = None,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,
                tenant_id=event.tenant_id,
                agent_id="event-indexer",
                session_id=event.session_id,
                task_id=event.task_id,
                model_id=self._embedding_model,
                correlation_id=correlation_id,
                metadata=metadata,
            )
        except Exception:
            LOGGER.warning("事件索引 embedding 用量落账失败", exc_info=True)
