"""事件内容的 Token 预算切分（Chunk Chain 的唯一生成口径）。

为什么复用 estimate_tokens 而不是引入分词器：全仓预算口径一致（CJK 1:1、
其余 3 字符/token），切分边界与上下文预算不会互相打架；也不引入新的
供应链依赖。Tokenizer 升级时通过 chunker_version 识别旧投影并重建。

切分规则：
1. 正文 token 数不超过 chunk_threshold_tokens：不切分（事件本身即检索单元）。
2. 超过阈值：按 chunk_size_tokens 目标长度切分，优先落在段落 / 换行 /
   句子 / 分句 / 空白边界；chunk_max_tokens 为硬上限。
3. 相邻 Chunk 重叠 chunk_overlap_tokens，保证跨边界语义连续。
4. chunk_id = UUIDv5(命名空间, 租户:事件:序号:内容Hash)，重建稳定。
"""

from __future__ import annotations

import hashlib
import uuid
from array import array
from dataclasses import dataclass

from agentos.domain.event import AgentEvent
from agentos.domain.event_chunk import EventChunk
from agentos.domain.event_content import CHUNKABLE_EVENT_TYPES, extract_event_content
from agentos.domain.model_history import is_cjk_char

# 与 estimate_tokens 同口径：一个 token 折合 3 个非 CJK 字符。
_UNITS_PER_TOKEN = 3
# hash 只用于标识内容版本，不参与安全校验。
_CHUNK_ID_NAMESPACE = uuid.NAMESPACE_URL

# 边界优先级：段落 > 换行 > 句末 > 分句 > 空白。取优先级最高且落在窗口内
# 的最后一个标记，保证 Chunk 尽量在自然语义边界结束。
_BOUNDARY_MARKERS: tuple[str, ...] = (
    "\n\n",
    "\n",
    "。",
    "！",
    "？",
    "；",
    ". ",
    "! ",
    "? ",
    "; ",
    "，",
    ", ",
    " ",
)


@dataclass(frozen=True, slots=True)
class ChunkingConfig:
    """切分参数；数值进入 chunker_version，改动即触发重建。"""

    threshold_tokens: int = 800
    size_tokens: int = 500
    overlap_tokens: int = 60
    max_tokens: int = 700

    def __post_init__(self) -> None:
        if self.threshold_tokens < 1:
            raise ValueError("chunk_threshold_tokens 必须为正整数")
        if self.size_tokens < 1 or self.size_tokens > self.max_tokens:
            raise ValueError("chunk_size_tokens 必须为正且不超过 chunk_max_tokens")
        if self.overlap_tokens < 0 or self.overlap_tokens >= self.size_tokens:
            raise ValueError("chunk_overlap_tokens 必须小于 chunk_size_tokens")

    @property
    def version(self) -> str:
        """切分口径标识；参数或算法变化时必须变更。"""
        return (
            "chunker.v1;tok=cjk1-ascii3"
            f";threshold={self.threshold_tokens}"
            f";size={self.size_tokens}"
            f";overlap={self.overlap_tokens}"
            f";max={self.max_tokens}"
        )


@dataclass(frozen=True, slots=True)
class ChunkDraft:
    """切分结果（未落库前的纯数据）。"""

    chunk_index: int
    start_offset: int
    end_offset: int
    content: str
    content_hash: str


def _token_units(content: str) -> array[int]:
    """每个字符边界累计的 token 单位（CJK=3，其余=1）。"""
    units = array("i", [0])
    total = 0
    for char in content:
        total += _UNITS_PER_TOKEN if is_cjk_char(char) else 1
        units.append(total)
    return units


def _tokens_at(units: array[int], index: int) -> int:
    """字符边界 index 处的 token 估算；与 estimate_tokens 同口径。"""
    return (units[index] + _UNITS_PER_TOKEN - 1) // _UNITS_PER_TOKEN


def _offset_at_tokens(units: array[int], total_chars: int, target_tokens: int) -> int:
    """返回累计 token 首次达到 target_tokens 的字符偏移。"""
    lo, hi = 0, total_chars
    while lo < hi:
        mid = (lo + hi) // 2
        if _tokens_at(units, mid) >= target_tokens:
            hi = mid
        else:
            lo = mid + 1
    return lo


def _snap_boundary(
    content: str,
    units: array[int],
    start: int,
    end: int,
    config: ChunkingConfig,
) -> int:
    """把硬切点回退到自然边界；找不到合适边界时返回原切点。"""
    start_tokens = _tokens_at(units, start)
    # 边界回退不得把 Chunk 压到目标长度的 2/5 以下，否则退化成分片拼接。
    min_tokens = start_tokens + max(1, config.size_tokens * 2 // 5)
    min_end = _offset_at_tokens(units, len(content), min_tokens)
    if min_end >= end:
        return end
    for marker in _BOUNDARY_MARKERS:
        index = content.rfind(marker, min_end, end)
        if index == -1:
            continue
        candidate = index + len(marker)
        if _tokens_at(units, candidate) <= start_tokens + config.max_tokens:
            return candidate
    return end


def split_content(content: str, config: ChunkingConfig) -> list[ChunkDraft]:
    """按 Token 预算切分正文；不超过阈值或正文为空时返回空列表。"""
    if not content:
        return []
    units = _token_units(content)
    total_chars = len(content)
    if _tokens_at(units, total_chars) <= config.threshold_tokens:
        return []

    drafts: list[ChunkDraft] = []
    start = 0
    start_tokens = 0
    while start < total_chars:
        end = _offset_at_tokens(units, total_chars, start_tokens + config.size_tokens)
        if end <= start:
            end = min(total_chars, start + 1)
        if end < total_chars:
            end = _snap_boundary(content, units, start, end, config)

        text = content[start:end]
        drafts.append(
            ChunkDraft(
                chunk_index=len(drafts),
                start_offset=start,
                end_offset=end,
                content=text,
                content_hash=hashlib.sha256(text.encode("utf-8")).hexdigest(),
            )
        )
        if end >= total_chars:
            break

        end_tokens = _tokens_at(units, end)
        next_start_tokens = max(start_tokens + 1, end_tokens - config.overlap_tokens)
        next_start = _offset_at_tokens(units, total_chars, next_start_tokens)
        # 重叠区不得吞掉整个 Chunk：兜底推进到本 Chunk 末尾。
        if next_start <= start or next_start >= end:
            next_start = end
        start, start_tokens = next_start, _tokens_at(units, next_start)
    return drafts


def chunk_event(event: AgentEvent, config: ChunkingConfig) -> list[EventChunk]:
    """生成事件内的 Chunk 链；不可切分或未超过阈值时返回空列表。"""
    if event.event_type.value not in CHUNKABLE_EVENT_TYPES:
        return []
    if event.sequence is None:
        return []
    drafts = split_content(extract_event_content(event), config)
    if not drafts:
        return []

    chunk_ids = [
        uuid.uuid5(
            _CHUNK_ID_NAMESPACE,
            f"{event.tenant_id}:{event.id}:{draft.chunk_index}:{draft.content_hash}",
        )
        for draft in drafts
    ]
    version = config.version
    chunks: list[EventChunk] = []
    for position, draft in enumerate(drafts):
        chunks.append(
            EventChunk(
                chunk_id=chunk_ids[position],
                tenant_id=event.tenant_id,
                session_id=event.session_id,
                source_event_id=event.id,
                source_event_sequence=event.sequence,
                chunk_index=draft.chunk_index,
                prev_chunk_id=chunk_ids[position - 1] if position > 0 else None,
                next_chunk_id=(chunk_ids[position + 1] if position + 1 < len(chunk_ids) else None),
                start_offset=draft.start_offset,
                end_offset=draft.end_offset,
                content=draft.content,
                content_hash=draft.content_hash,
                chunker_version=version,
            )
        )
    return chunks
