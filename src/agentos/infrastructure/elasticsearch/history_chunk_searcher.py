"""历史 Chunk 的 ES 混合检索（BM25 + kNN + RRF + 重排 + 去重 + Token 预算）。

检索流水线（与设计文档一致）：
1. 生成查询向量；Embedding 不可用或失败时降级为纯 BM25。
2. BM25 与 kNN 并行召回，Python 侧 RRF 融合（rank_constant=60）。
3. 租户 / Session / sequence 上界在 ES filter 内收紧。
4. 重排；重排失败保持检索顺序。
5. 去重：同 Chunk 双路命中只保留一份；同一来源事件的相邻重叠 Chunk
   受「每事件上限 + 偏移重叠检测」约束，不允许占满 TopK。
6. Token 预算截断后返回命中；ES 故障抛出 HistorySearchError（由工具层
   明确告知模型，不静默降级成「没有历史」）。
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from agentos.application.ports.embedding import (
    EmbeddingError,
    EmbeddingPort,
    UsageAwareEmbeddingPort,
)
from agentos.application.ports.history_search import HistorySearchError, HistorySearchHit
from agentos.application.ports.reranker import (
    RerankerError,
    RerankerPort,
    UsageAwareRerankerPort,
)
from agentos.application.ports.usage import UsageRecorder
from agentos.domain.event_content import CHUNKABLE_EVENT_TYPES, extract_event_content
from agentos.domain.model_history import estimate_tokens

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

_RECALL_SIZE = 50
_RANK_CONSTANT = 60
_DEFAULT_TAIL_FALLBACK_LIMIT = 40
_TAIL_SNIPPET_MAX_CHARS = 1800
_QUERY_TOKEN_RE = re.compile(r"[a-zA-Z0-9_\-:.]{2,}|[\u4e00-\u9fff]{2,}")

_SOURCE_FIELDS = [
    "doc_type",
    "chunk_id",
    "event_id",
    "tenant_id",
    "session_id",
    "source_sequence",
    "event_type",
    "chunk_index",
    "prev_chunk_id",
    "next_chunk_id",
    "prev_event_id",
    "next_event_id",
    "start_offset",
    "end_offset",
    "content",
]


@dataclass(frozen=True, slots=True)
class _Candidate:
    hit: HistorySearchHit
    score: float


def _optional_uuid(value: Any) -> uuid.UUID | None:
    if not value:
        return None
    try:
        return uuid.UUID(str(value))
    except (TypeError, ValueError):
        return None


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _hit_to_candidate(hit: dict[str, Any], score: float) -> _Candidate | None:
    source = hit.get("_source", {})
    doc_type = source.get("doc_type")
    if doc_type not in {"chunk", "event", "summary"}:
        return None
    event_id = _optional_uuid(source.get("event_id"))
    session_id = _optional_uuid(source.get("session_id"))
    sequence = _optional_int(source.get("source_sequence"))
    content = source.get("content")
    if event_id is None or session_id is None or sequence is None:
        return None
    if not isinstance(content, str) or not content:
        return None
    hit_chunk = HistorySearchHit(
        doc_type=doc_type,
        event_id=event_id,
        source_sequence=sequence,
        event_type=str(source.get("event_type", "")),
        content=content,
        score=score,
        session_id=session_id,
        chunk_id=_optional_uuid(source.get("chunk_id")),
        chunk_index=_optional_int(source.get("chunk_index")),
        prev_chunk_id=_optional_uuid(source.get("prev_chunk_id")),
        next_chunk_id=_optional_uuid(source.get("next_chunk_id")),
        prev_event_id=_optional_uuid(source.get("prev_event_id")),
        next_event_id=_optional_uuid(source.get("next_event_id")),
        start_offset=_optional_int(source.get("start_offset")),
        end_offset=_optional_int(source.get("end_offset")),
    )
    return _Candidate(hit=hit_chunk, score=score)


class ElasticsearchHistoryChunkSearcher:
    """历史 Chunk 级混合检索实现（HistorySearchPort）。"""

    def __init__(
        self,
        es_client: Any,
        embedding_port: EmbeddingPort,
        *,
        index_name: str,
        reranker_port: RerankerPort | None = None,
        recall_size: int = _RECALL_SIZE,
        max_tokens: int = 3000,
        usage_recorder: UsageRecorder | None = None,
        embedding_model: str | None = None,
        reranker_model: str | None = None,
        uow_factory: Callable[[], UnitOfWork] | None = None,
        tail_fallback_limit: int = _DEFAULT_TAIL_FALLBACK_LIMIT,
    ) -> None:
        self._es = es_client
        self._embedding = embedding_port
        self._reranker = reranker_port
        self._index = index_name
        self._recall_size = recall_size
        self._max_tokens = max_tokens
        self._usage_recorder = usage_recorder
        self._embedding_model = embedding_model
        self._reranker_model = reranker_model
        # 可选 PG 尾部兜底：用于覆盖「刚写入 PG、异步索引尚在排队」的新鲜度窗口。
        self._uow_factory = uow_factory
        self._tail_fallback_limit = max(0, tail_fallback_limit)

    async def search(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[HistorySearchHit]:
        if not query.strip() or top_k <= 0 or max_sequence <= 0:
            return []

        query_vector = await self._embed_query(
            query,
            session_id=session_id,
            tenant_id=tenant_id,
            max_sequence=max_sequence,
        )
        hits, es_max_seq = await self._recall(
            query, query_vector, session_id, tenant_id, max_sequence
        )
        candidates = [c for hit in hits if (c := _hit_to_candidate(hit, hit.get("_score", 0.0)))]

        if self._uow_factory is not None and self._tail_fallback_limit > 0:
            seen_event_ids = {candidate.hit.event_id for candidate in candidates}
            tail_candidates = await self._recall_tail_from_pg(
                query=query,
                session_id=session_id,
                tenant_id=tenant_id,
                max_sequence=max_sequence,
                es_max_seq=es_max_seq,
                seen_event_ids=seen_event_ids,
                limit=min(top_k, 10),
            )
            if tail_candidates:
                candidates.extend(tail_candidates)

        if not candidates:
            return []

        ordered = await self._rerank(query, candidates, top_k, session_id, tenant_id, max_sequence)
        return self._select(ordered, top_k)

    async def _recall_tail_from_pg(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        es_max_seq: int | None,
        seen_event_ids: set[uuid.UUID],
        limit: int,
    ) -> list[_Candidate]:
        """仅当 ES 尚未追平 PG 最新序号时，对未追平尾部事件做轻量关键词补召回。

        已追平（PG.latest_sequence <= es_max_seq）时直接跳过 load_session_events，
        把高并发下正常会话的 PG 正文读取开销降为 0；未追平时只拉 (es_max_seq, upper]
        区间（受 tail_fallback_limit 兜底上限约束）。
        """
        assert self._uow_factory is not None
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        try:
            with tenant_scope(tenant_id):
                async with self._uow_factory() as uow:
                    latest = await uow.events.latest_sequence(session_id, tenant_id)
                    if latest is None:
                        return []
                    upper = min(latest, max_sequence)
                    if es_max_seq is not None and upper <= es_max_seq:
                        return []
                    floor_seq = max(0, upper - self._tail_fallback_limit)
                    after_seq = max(es_max_seq, floor_seq) if es_max_seq is not None else floor_seq
                    tail_events = await uow.events.load_session_events(
                        session_id,
                        tenant_id,
                        after_sequence=after_seq,
                    )
        except Exception as exc:
            LOGGER.warning("历史检索 PG 尾部兜底读取失败，忽略兜底结果：%s", exc)
            return []

        terms = _extract_query_terms(query)
        if not terms:
            return []

        scored: list[_Candidate] = []
        query_lower = query.strip().lower()
        for event in tail_events:
            if (
                event.id in seen_event_ids
                or event.sequence is None
                or event.sequence > max_sequence
                or event.event_type.value not in CHUNKABLE_EVENT_TYPES
            ):
                continue
            content = extract_event_content(event)
            if not content:
                continue
            score, match_pos = _score_tail_content(content, query_lower, terms)
            if score <= 0.0:
                continue
            snippet, start_offset, end_offset = _slice_around_match(content, match_pos)
            scored.append(
                _Candidate(
                    hit=HistorySearchHit(
                        doc_type="event",
                        event_id=event.id,
                        source_sequence=event.sequence,
                        event_type=event.event_type.value,
                        content=snippet,
                        score=score,
                        session_id=session_id,
                        start_offset=start_offset,
                        end_offset=end_offset,
                    ),
                    score=score,
                )
            )
        scored.sort(key=lambda item: (item.score, item.hit.source_sequence), reverse=True)
        return scored[:limit]

    async def _recall(
        self,
        query: str,
        query_vector: list[float] | None,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
    ) -> tuple[list[dict[str, Any]], int | None]:
        filters = [
            {"term": {"session_id": str(session_id)}},
            {"term": {"tenant_id": tenant_id}},
            {"range": {"source_sequence": {"lte": max_sequence}}},
            {"terms": {"doc_type": ["chunk", "event", "summary"]}},
        ]
        bm25_body: dict[str, Any] = {
            "query": {"bool": {"must": {"match": {"content": query}}, "filter": filters}},
            "size": self._recall_size,
            "_source": _SOURCE_FIELDS,
        }
        if self._uow_factory is not None and self._tail_fallback_limit > 0:
            # 在同一次 BM25 请求内顺带统计该 Session 在 ES 中已索引的最大 source_sequence
            # （global+filter 不受 match 词项过滤影响，零额外网络往返）。
            bm25_body["aggs"] = {
                "session_scope": {
                    "global": {},
                    "aggs": {
                        "in_session": {
                            "filter": {"bool": {"filter": filters}},
                            "aggs": {"max_seq": {"max": {"field": "source_sequence"}}},
                        }
                    },
                }
            }
        if query_vector is None:
            try:
                response = await self._es.search(index=self._index, body=bm25_body)
            except Exception as exc:
                raise HistorySearchError(f"历史检索 BM25 查询失败：{exc}") from exc
            return list(response.get("hits", {}).get("hits", [])), _extract_es_max_seq(response)

        knn_body = {
            "knn": {
                "field": "content_vector",
                "query_vector": query_vector,
                "k": self._recall_size,
                "num_candidates": max(self._recall_size * 4, 100),
                "filter": filters,
            },
            "size": self._recall_size,
            "_source": _SOURCE_FIELDS,
        }
        responses = await asyncio.gather(
            self._es.search(index=self._index, body=bm25_body),
            self._es.search(index=self._index, body=knn_body),
            return_exceptions=True,
        )
        bm25_resp: Any = responses[0]
        knn_resp: Any = responses[1]
        for response in (bm25_resp, knn_resp):
            if isinstance(response, asyncio.CancelledError):
                raise response
        if isinstance(bm25_resp, Exception) and isinstance(knn_resp, Exception):
            raise HistorySearchError(
                f"历史检索 BM25 与 KNN 查询均失败：BM25={bm25_resp}; KNN={knn_resp}"
            )
        if isinstance(bm25_resp, Exception):
            LOGGER.warning("历史检索 BM25 失败，使用 KNN 结果：%s", bm25_resp)
            return list(knn_resp.get("hits", {}).get("hits", [])), None
        es_max_seq = _extract_es_max_seq(bm25_resp)
        if isinstance(knn_resp, Exception):
            LOGGER.warning("历史检索 KNN 失败，使用 BM25 结果：%s", knn_resp)
            return list(bm25_resp.get("hits", {}).get("hits", [])), es_max_seq

        bm25_hits = bm25_resp.get("hits", {}).get("hits", [])
        knn_hits = knn_resp.get("hits", {}).get("hits", [])
        fused = self._rrf_fusion(bm25_hits, knn_hits)
        return [{**hit, "_score": score} for hit, score in fused[: self._recall_size]], es_max_seq

    def _rrf_fusion(
        self,
        bm25_hits: list[dict[str, Any]],
        knn_hits: list[dict[str, Any]],
    ) -> list[tuple[dict[str, Any], float]]:
        """按文档 ID 融合两路召回；同一文档在双路命中只保留一份。"""
        scores: dict[str, float] = {}
        hit_map: dict[str, dict[str, Any]] = {}
        for branch in (bm25_hits, knn_hits):
            for rank, hit in enumerate(branch, start=1):
                doc_id = str(hit.get("_id", ""))
                if not doc_id:
                    continue
                scores[doc_id] = scores.get(doc_id, 0.0) + 1.0 / (_RANK_CONSTANT + rank)
                hit_map.setdefault(doc_id, hit)
        ordered = sorted(scores, key=lambda doc_id: scores[doc_id], reverse=True)
        return [(hit_map[doc_id], scores[doc_id]) for doc_id in ordered]

    async def _rerank(
        self,
        query: str,
        candidates: list[_Candidate],
        top_k: int,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
    ) -> list[_Candidate]:
        if self._reranker is None:
            return candidates
        texts = [candidate.hit.content for candidate in candidates]
        rerank_top = min(len(candidates), max(top_k * 3, top_k))
        try:
            if isinstance(self._reranker, UsageAwareRerankerPort):
                ranked, usage = await self._reranker.rerank_with_usage(
                    query, texts, top_k=rerank_top
                )
                await self._record_rerank_usage(
                    usage,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    max_sequence=max_sequence,
                )
            else:
                ranked = await self._reranker.rerank(query, texts, top_k=rerank_top)
        except RerankerError as exc:
            LOGGER.warning("历史检索重排失败，保持检索顺序：%s", exc)
            return candidates

        ordered: list[_Candidate] = []
        seen: set[int] = set()
        for result in ranked:
            index = result.index
            if not isinstance(index, int) or isinstance(index, bool):
                continue
            if index < 0 or index >= len(candidates) or index in seen:
                continue
            seen.add(index)
            ordered.append(candidates[index])
        # 重排未覆盖的候选按原顺序补在后面，避免候选被意外丢弃。
        ordered.extend(candidate for index, candidate in enumerate(candidates) if index not in seen)
        return ordered

    def _select(self, candidates: list[_Candidate], top_k: int) -> list[HistorySearchHit]:
        """去重 + Token 预算截断，返回最终命中。"""
        per_event_limit = max(1, top_k // 3)
        spans: dict[uuid.UUID, list[tuple[int, int]]] = {}
        selected: list[HistorySearchHit] = []
        budget = 0
        for candidate in candidates:
            if len(selected) >= top_k:
                break
            hit = candidate.hit
            event_spans = spans.setdefault(hit.event_id, [])
            if len(event_spans) >= per_event_limit:
                continue
            if hit.start_offset is not None and hit.end_offset is not None:
                overlaps = any(
                    hit.start_offset < end and hit.end_offset > start for start, end in event_spans
                )
                if overlaps:
                    continue
            cost = estimate_tokens(hit.content)
            if selected and budget + cost > self._max_tokens:
                break
            selected.append(hit)
            budget += cost
            if hit.start_offset is not None and hit.end_offset is not None:
                event_spans.append((hit.start_offset, hit.end_offset))
        return selected

    async def _embed_query(
        self,
        query: str,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
    ) -> list[float] | None:
        try:
            if isinstance(self._embedding, UsageAwareEmbeddingPort):
                vector, usage = await self._embedding.embed_with_usage(query)
                await self._record_embedding_usage(
                    usage,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    max_sequence=max_sequence,
                )
                return vector
            return await self._embedding.embed(query)
        except EmbeddingError as exc:
            LOGGER.warning("历史检索 Embedding 不可用，降级纯 BM25：%s", exc)
            return None

    async def _record_embedding_usage(
        self,
        usage: Any,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,
                tenant_id=tenant_id,
                agent_id="history-search",
                session_id=session_id,
                model_id=self._embedding_model,
                correlation_id=f"embedding:history-search:{session_id}:{max_sequence}",
            )
        except Exception:
            LOGGER.warning("历史检索 embedding 用量落账失败", exc_info=True)

    async def _record_rerank_usage(
        self,
        usage: Any,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,
                tenant_id=tenant_id,
                agent_id="history-search",
                session_id=session_id,
                model_id=self._reranker_model,
                correlation_id=f"rerank:history-search:{session_id}:{max_sequence}",
            )
        except Exception:
            LOGGER.warning("历史检索重排用量落账失败", exc_info=True)


def _extract_es_max_seq(response: dict[str, Any]) -> int | None:
    """从 BM25 响应的 global+filter 聚合中提取当前 Session 在 ES 已索引的最大序号。"""
    aggs = response.get("aggregations")
    if not isinstance(aggs, dict):
        return None
    scope = aggs.get("session_scope")
    if not isinstance(scope, dict):
        return None
    in_session = scope.get("in_session")
    if not isinstance(in_session, dict):
        return None
    max_seq = in_session.get("max_seq")
    if not isinstance(max_seq, dict):
        return None
    value = max_seq.get("value")
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _extract_query_terms(query: str) -> list[str]:
    """从查询中提取用于 PG 尾部匹配的词项（英文/编号/中文片段）。"""
    lowered = query.strip().lower()
    if not lowered:
        return []
    tokens: list[str] = []
    seen: set[str] = set()
    for match in _QUERY_TOKEN_RE.findall(lowered):
        if match not in seen:
            seen.add(match)
            tokens.append(match)
        # 中文长短语补 2-gram，避免整句未完全连续时漏召回。
        if len(match) > 2 and all("\u4e00" <= ch <= "\u9fff" for ch in match):
            for idx in range(len(match) - 1):
                gram = match[idx : idx + 2]
                if gram not in seen:
                    seen.add(gram)
                    tokens.append(gram)
    if not tokens:
        tokens.append(lowered)
    return tokens


def _score_tail_content(content: str, query_lower: str, terms: list[str]) -> tuple[float, int]:
    """对单条 PG 尾部事件计算轻量匹配分与首个命中字符偏移。"""
    lowered = content.lower()
    first_pos = lowered.find(query_lower) if len(query_lower) >= 2 else -1
    score = 0.0
    if first_pos != -1:
        score += 2.0
    matched_terms = 0
    for term in terms:
        pos = lowered.find(term)
        if pos != -1:
            matched_terms += 1
            if first_pos == -1 or pos < first_pos:
                first_pos = pos
    if matched_terms == 0 and score == 0.0:
        return 0.0, -1
    score += matched_terms / max(len(terms), 1)
    return score, max(0, first_pos)


def _slice_around_match(content: str, match_pos: int) -> tuple[str, int, int]:
    """长正文以命中位置为中心截取窗口片段，防止尾部兜底撑爆预算。"""
    total = len(content)
    if total <= _TAIL_SNIPPET_MAX_CHARS:
        return content, 0, total
    half = _TAIL_SNIPPET_MAX_CHARS // 2
    start = max(0, match_pos - half)
    end = min(total, start + _TAIL_SNIPPET_MAX_CHARS)
    start = max(0, end - _TAIL_SNIPPET_MAX_CHARS)
    return content[start:end], start, end
