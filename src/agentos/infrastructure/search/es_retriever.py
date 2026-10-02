"""ESRetriever 生产实现：BM25 + dense vector 混合检索 + 重排。

Elasticsearch 8.x hybrid search：
  - BM25（text 字段关键字匹配）
  - kNN（dense_vector 字段语义相似度）
  - RRF（Reciprocal Rank Fusion）自动融合两路结果

索引 mapping 需预先建好（见 migration 脚本或 bootstrap 方法）：
  {
    "mappings": {
      "properties": {
        "session_id": { "type": "keyword" },
        "tenant_id":  { "type": "keyword" },
        "sequence":   { "type": "integer" },
        "role":       { "type": "keyword" },
        "content":    { "type": "text", "analyzer": "ik_max_word" },
        "content_vector": { "type": "dense_vector", "dims": 1536, "index": true, "similarity": "cosine" },
        "occurred_at": { "type": "date" }
      }
    }
  }
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from agentos.runtime.memory_context_engine import ESRetriever, RetrievedChunk

LOGGER = logging.getLogger(__name__)

# 每次检索返回的最大候选数量（在重排前）
_CANDIDATE_SIZE = 20
# dense vector 维度（需与 Embedding 模型一致）
_VECTOR_DIMS = 1536


class ProductionESRetriever(ESRetriever):
    """Elasticsearch 8.x 混合检索实现。

    BM25 + kNN hybrid search，结果通过 RRF 融合后返回 top_k 条。
    向量化调用 AI 中台 Embedding 接口（gRPC）或本地 Stub。

    使用方式：
        retriever = ProductionESRetriever(
            es_url="https://es:9200",
            embed_fn=your_embed_function,
        )
        chunks = await retriever.retrieve(query="...", session_id="...", tenant_id="...")
    """

    def __init__(
        self,
        es_url: str,
        index_name: str = "agentos_events",
        api_key: str = "",
        embed_fn: "EmbedFn | None" = None,
    ) -> None:
        self._es_url = es_url
        self._index_name = index_name
        self._api_key = api_key
        self._embed_fn = embed_fn  # None 时退化为纯 BM25
        self._client: Any = None

    async def _get_client(self) -> Any:
        if self._client is None:
            try:
                from elasticsearch import AsyncElasticsearch  # type: ignore[import-untyped]
            except ImportError as exc:
                raise ImportError(
                    "elasticsearch 未安装，请添加依赖：uv add 'elasticsearch>=8.0,<9'"
                ) from exc
            kwargs: dict[str, Any] = {"hosts": [self._es_url]}
            if self._api_key:
                kwargs["api_key"] = self._api_key
            self._client = AsyncElasticsearch(**kwargs)
        return self._client

    async def retrieve(
        self,
        *,
        query: str,
        session_id: str,
        tenant_id: str,
        top_k: int = 5,
    ) -> list[RetrievedChunk]:
        """BM25 + kNN 混合检索，返回按相关性排序的 top_k 条历史片段。"""
        if self._embed_fn is not None:
            return await self._hybrid_search(
                query=query, session_id=session_id, tenant_id=tenant_id, top_k=top_k
            )
        return await self._bm25_only(
            query=query, session_id=session_id, tenant_id=tenant_id, top_k=top_k
        )

    async def _hybrid_search(
        self, *, query: str, session_id: str, tenant_id: str, top_k: int
    ) -> list[RetrievedChunk]:
        """BM25 + kNN + RRF 融合检索。"""
        assert self._embed_fn is not None
        vector = await self._embed_fn(query)
        client = await self._get_client()

        body = {
            "size": top_k,
            "query": {
                "bool": {
                    "must": [
                        {"term": {"session_id": session_id}},
                        {"term": {"tenant_id": tenant_id}},
                    ],
                    "should": [{"match": {"content": query}}],
                }
            },
            "knn": {
                "field": "content_vector",
                "query_vector": vector,
                "k": _CANDIDATE_SIZE,
                "num_candidates": _CANDIDATE_SIZE * 2,
                "filter": [
                    {"term": {"session_id": session_id}},
                    {"term": {"tenant_id": tenant_id}},
                ],
            },
            "rank": {"rrf": {"window_size": _CANDIDATE_SIZE, "rank_constant": 20}},
        }

        response = await client.search(index=self._index_name, body=body)
        return self._parse_hits(response, top_k)

    async def _bm25_only(
        self, *, query: str, session_id: str, tenant_id: str, top_k: int
    ) -> list[RetrievedChunk]:
        """纯 BM25 检索（无 Embedding 时的降级路径）。"""
        client = await self._get_client()
        body = {
            "size": top_k,
            "query": {
                "bool": {
                    "must": [
                        {"term": {"session_id": session_id}},
                        {"term": {"tenant_id": tenant_id}},
                        {"match": {"content": query}},
                    ]
                }
            },
            "sort": [{"_score": "desc"}, {"sequence": "asc"}],
        }
        response = await client.search(index=self._index_name, body=body)
        return self._parse_hits(response, top_k)

    def _parse_hits(self, response: Any, top_k: int) -> list[RetrievedChunk]:
        hits = response.get("hits", {}).get("hits", [])[:top_k]
        chunks = []
        for hit in hits:
            src = hit.get("_source", {})
            content = str(src.get("content", ""))
            if not content:
                continue
            chunks.append(
                RetrievedChunk(
                    session_id=str(src.get("session_id", "")),
                    sequence=int(src.get("sequence", 0)),
                    role=str(src.get("role", "user")),
                    content=content[:800],
                    score=float(hit.get("_score") or 0.0),
                )
            )
        return chunks

    async def shutdown(self) -> None:
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def ensure_index(self) -> None:
        """确保 ES 索引存在（启动时调用一次）；已存在时幂等忽略。"""
        client = await self._get_client()
        exists = await client.indices.exists(index=self._index_name)
        if exists:
            return

        mapping = {
            "mappings": {
                "properties": {
                    "session_id":      {"type": "keyword"},
                    "tenant_id":       {"type": "keyword"},
                    "sequence":        {"type": "integer"},
                    "event_type":      {"type": "keyword"},
                    "role":            {"type": "keyword"},
                    "content":         {"type": "text"},
                    "content_vector":  {
                        "type": "dense_vector",
                        "dims": _VECTOR_DIMS,
                        "index": True,
                        "similarity": "cosine",
                    },
                    "occurred_at": {"type": "date"},
                }
            }
        }
        await client.indices.create(index=self._index_name, body=mapping)
        LOGGER.info("ES 索引已创建", extra={"index": self._index_name})


# 向量化函数类型别名
class EmbedFn:
    async def __call__(self, text: str) -> list[float]:  # type: ignore[return]
        ...
