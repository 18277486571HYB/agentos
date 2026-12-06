"""历史 Chunk 检索的融合与选取规则（纯函数级）。"""

from __future__ import annotations

import uuid
from typing import Any

from agentos.application.ports.history_search import HistorySearchHit
from agentos.infrastructure.elasticsearch.history_chunk_searcher import (
    ElasticsearchHistoryChunkSearcher,
    _Candidate,
    _hit_to_candidate,
)

SESSION_ID = uuid.uuid4()
TENANT = "tenant-a"


def _hit(
    *,
    event_id: uuid.UUID | None = None,
    chunk_index: int | None = 0,
    start: int | None = 0,
    end: int | None = 500,
    content: str = "片段",
    sequence: int = 1,
) -> HistorySearchHit:
    return HistorySearchHit(
        doc_type="chunk" if chunk_index is not None else "event",
        event_id=event_id or uuid.uuid4(),
        source_sequence=sequence,
        event_type="tool_result",
        content=content,
        score=1.0,
        session_id=SESSION_ID,
        chunk_id=uuid.uuid4() if chunk_index is not None else None,
        chunk_index=chunk_index,
        start_offset=start,
        end_offset=end,
    )


def _searcher(max_tokens: int = 10_000) -> ElasticsearchHistoryChunkSearcher:
    # 只测纯函数，不接触 ES 客户端。
    return ElasticsearchHistoryChunkSearcher(
        es_client=Any,
        embedding_port=Any,  # type: ignore[arg-type]
        index_name="history",
        max_tokens=max_tokens,
    )


def test_same_chunk_hit_twice_is_deduplicated_by_doc_id() -> None:
    """同 Chunk 在 BM25 / kNN 双路命中时只保留一份，分数累加。"""
    doc = {"_id": "chunk:c1", "_source": {}}
    fused = _searcher()._rrf_fusion([doc], [doc])
    assert len(fused) == 1
    assert fused[0][1] == 2 * (1.0 / 61)


def test_overlapping_chunks_of_same_event_do_not_fill_top_k() -> None:
    event_id = uuid.uuid4()
    candidates = [
        _Candidate(
            hit=_hit(event_id=event_id, chunk_index=i, start=i * 100, end=i * 100 + 500), score=1.0
        )
        for i in range(6)
    ]
    selected = _searcher()._select(candidates, top_k=6)
    # 每事件上限 max(1, 6//3)=2；与已选片段重叠的都被跳过（[0,500) 之后
    # 只有恰好相邻不重叠的 [500,1000) 能再入选）。
    assert [hit.chunk_index for hit in selected] == [0, 5]


def test_per_event_limit_allows_two_disjoint_chunks() -> None:
    event_id = uuid.uuid4()
    candidates = [
        _Candidate(hit=_hit(event_id=event_id, chunk_index=0, start=0, end=100), score=1.0),
        _Candidate(hit=_hit(event_id=event_id, chunk_index=1, start=200, end=300), score=0.9),
        _Candidate(hit=_hit(event_id=event_id, chunk_index=2, start=400, end=500), score=0.8),
        _Candidate(hit=_hit(event_id=uuid.uuid4(), chunk_index=0, start=0, end=100), score=0.7),
    ]
    selected = _searcher()._select(candidates, top_k=6)
    assert [hit.chunk_index for hit in selected] == [0, 1, 0]


def test_token_budget_truncates_results() -> None:
    long_text = "字" * 600
    candidates = [
        _Candidate(
            hit=_hit(content=long_text, chunk_index=i, start=i * 1000, end=i * 1000 + 600),
            score=1.0,
        )
        for i in range(5)
    ]
    selected = _searcher(max_tokens=700)._select(candidates, top_k=5)
    assert len(selected) == 1


def test_hit_without_content_is_discarded() -> None:
    candidate = _hit_to_candidate(
        {
            "_id": "event:e1",
            "_source": {
                "doc_type": "event",
                "event_id": str(uuid.uuid4()),
                "session_id": str(SESSION_ID),
                "source_sequence": 1,
                "event_type": "user_message",
                "content": "",
            },
        },
        score=1.0,
    )
    assert candidate is None


def test_hit_from_unknown_doc_type_is_discarded() -> None:
    candidate = _hit_to_candidate(
        {
            "_id": "x",
            "_source": {
                "doc_type": "payload",
                "event_id": str(uuid.uuid4()),
                "session_id": str(SESSION_ID),
                "source_sequence": 1,
                "content": "文本",
            },
        },
        score=1.0,
    )
    assert candidate is None
