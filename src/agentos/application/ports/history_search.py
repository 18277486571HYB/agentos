"""历史检索（Chunk 级）的应用端口。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal, Protocol, runtime_checkable

HistoryDocType = Literal["chunk", "event", "summary"]


class HistorySearchError(Exception):
    """历史检索失败（ES 不可用或查询失败）；调用方应明确告知模型而非静默降级。"""


@dataclass(frozen=True, slots=True)
class HistorySearchHit:
    """一次历史检索命中的检索单元。

    长事件的命中是 chunk（带同事件内前后指针）；短事件与摘要事件直接以
    event / summary 文档命中，chunk_id 与 chunk_index 为空。
    """

    doc_type: HistoryDocType
    event_id: uuid.UUID
    source_sequence: int
    event_type: str
    content: str
    score: float
    session_id: uuid.UUID
    chunk_id: uuid.UUID | None = None
    chunk_index: int | None = None
    prev_chunk_id: uuid.UUID | None = None
    next_chunk_id: uuid.UUID | None = None
    prev_event_id: uuid.UUID | None = None
    next_event_id: uuid.UUID | None = None
    start_offset: int | None = None
    end_offset: int | None = None


@runtime_checkable
class HistorySearchPort(Protocol):
    """按语义检索当前 Session 历史的 Chunk / Event / Summary 检索单元。"""

    async def search(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[HistorySearchHit]:
        """返回按相关性排序、已按 Token 预算截断的命中；失败时抛出 HistorySearchError。"""
        ...
