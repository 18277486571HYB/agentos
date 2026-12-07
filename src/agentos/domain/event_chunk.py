"""Event Chunk：单个长事件内部切分出的可检索单元。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class EventChunk:
    """Chunk Chain 节点：正文 + 来源事件 + 同事件内前后指针。

    start_offset/end_offset 是相对来源事件 content 的字符偏移（左闭右开），
    用于把检索命中精确定位回原始正文。
    """

    chunk_id: uuid.UUID
    tenant_id: str
    session_id: uuid.UUID
    source_event_id: uuid.UUID
    source_event_sequence: int
    chunk_index: int
    prev_chunk_id: uuid.UUID | None
    next_chunk_id: uuid.UUID | None
    start_offset: int
    end_offset: int
    content: str
    content_hash: str
    chunker_version: str
