"""Token 预算切分（Chunk Chain）不变量测试。"""

from __future__ import annotations

import uuid
from dataclasses import replace

import pytest

from agentos.domain.chunking import ChunkingConfig, chunk_event, split_content
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.model_history import estimate_tokens

_CONFIG = ChunkingConfig()


def _long_text(sections: int = 12) -> str:
    return "\n\n".join(
        f"第{i}段。" + "这是用于验证切分边界与重叠行为的正文。" * 40 for i in range(sections)
    )


def test_empty_and_short_content_are_not_split() -> None:
    assert split_content("", _CONFIG) == []
    assert split_content("短文本", _CONFIG) == []
    # 恰好不超过阈值时不切分。
    short = "字" * _CONFIG.threshold_tokens
    assert split_content(short, _CONFIG) == []


def test_chunks_respect_budget_offsets_and_overlap() -> None:
    text = _long_text()
    drafts = split_content(text, _CONFIG)
    assert len(drafts) >= 2
    previous_end = 0
    for index, draft in enumerate(drafts):
        assert draft.chunk_index == index
        assert 0 <= draft.start_offset < draft.end_offset <= len(text)
        # 偏移能精确切回原文。
        assert text[draft.start_offset : draft.end_offset] == draft.content
        assert estimate_tokens(draft.content) <= _CONFIG.max_tokens
        if index > 0:
            # 相邻片段重叠但不重复整段：起点不超过上一段终点，且落后不超过重叠预算。
            assert draft.start_offset <= previous_end
            assert estimate_tokens(text[draft.start_offset : previous_end]) <= (
                _CONFIG.overlap_tokens + 1
            )
        previous_end = draft.end_offset
    assert drafts[-1].end_offset == len(text)


def test_config_version_encodes_parameters() -> None:
    version = _CONFIG.version
    for token in ("threshold=800", "size=500", "overlap=60", "max=700", "cjk1-ascii3"):
        assert token in version
    changed = ChunkingConfig(size_tokens=400)
    assert changed.version != version


@pytest.mark.parametrize(
    "kwargs",
    [
        {"threshold_tokens": 0},
        {"size_tokens": 0},
        {"size_tokens": 800, "max_tokens": 700},
        {"overlap_tokens": 500},
    ],
)
def test_invalid_config_rejected(kwargs: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        ChunkingConfig(**kwargs)


def _event(event_type: EventType, content: str, sequence: int | None = 1) -> AgentEvent:
    event = AgentEvent.create(
        tenant_id="tenant-a",
        session_id=uuid.uuid4(),
        event_type=event_type,
        payload={"content": content},
    )
    return event if sequence is None else replace(event, sequence=sequence)


def test_chunk_ids_are_deterministic_and_chained() -> None:
    event = _event(EventType.MODEL_RESPONSE, _long_text())
    first = chunk_event(event, _CONFIG)
    second = chunk_event(event, _CONFIG)
    assert [chunk.chunk_id for chunk in first] == [chunk.chunk_id for chunk in second]
    assert first[0].prev_chunk_id is None
    assert first[-1].next_chunk_id is None
    for left, right in zip(first, first[1:], strict=False):
        assert left.next_chunk_id == right.chunk_id
        assert right.prev_chunk_id == left.chunk_id
    assert all(chunk.chunker_version == _CONFIG.version for chunk in first)


def test_chunk_id_changes_with_chunker_version() -> None:
    event = _event(EventType.MODEL_RESPONSE, _long_text())
    base = chunk_event(event, _CONFIG)
    changed = chunk_event(event, ChunkingConfig(size_tokens=400))
    assert base[0].chunk_id != changed[0].chunk_id


def test_summary_and_short_events_are_not_chunked() -> None:
    summary = AgentEvent.create(
        tenant_id="tenant-a",
        session_id=uuid.uuid4(),
        event_type=EventType.CONTEXT_COMPACTED,
        payload={"summary": _long_text()},
    )
    summary = replace(summary, sequence=1)
    assert chunk_event(summary, _CONFIG) == []
    short = _event(EventType.USER_MESSAGE, "短消息")
    assert chunk_event(short, _CONFIG) == []


def test_tool_result_content_includes_tool_prefix() -> None:
    """切分内容与 ES 检索正文同口径：tool_result 带 [tool:名称] 前缀。"""
    event = AgentEvent.create(
        tenant_id="tenant-a",
        session_id=uuid.uuid4(),
        event_type=EventType.TOOL_RESULT,
        payload={"tool_name": "ops.list_events", "output": _long_text()},
    )
    event = replace(event, sequence=1)
    chunks = chunk_event(event, _CONFIG)
    assert chunks
    assert chunks[0].content.startswith("[tool:ops.list_events] ")
