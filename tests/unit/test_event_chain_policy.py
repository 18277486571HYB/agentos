"""EventChainPolicy 收录口径测试。"""

from __future__ import annotations

from agentos.domain.event import EventType
from agentos.domain.event_chain import EventChainPolicy

# 明确不进链的四类：派生摘要、计费统计、流式分片、重试注记。
_EXCLUDED = {
    EventType.CONTEXT_COMPACTED,
    EventType.USAGE_RECORDED,
    EventType.MODEL_STREAM_DELTA,
    EventType.RETRY,
}


def test_only_declared_derived_event_types_are_excluded() -> None:
    """除四类派生事件外，当前所有事件类型都进入 Event Chain。"""
    in_chain = {event_type for event_type in EventType if EventChainPolicy.in_chain(event_type)}
    assert in_chain == set(EventType) - _EXCLUDED
    assert len(in_chain) + len(_EXCLUDED) == len(list(EventType))


def test_derived_event_types_never_enter_chain() -> None:
    for event_type in _EXCLUDED:
        assert EventChainPolicy.in_chain(event_type) is False


def test_unknown_event_type_fails_closed() -> None:
    """不在收录集合内的类型一律不进链，避免脏链。"""

    class _Unknown:
        value = "future_event_type"

    assert EventChainPolicy.in_chain(_Unknown()) is False  # type: ignore[arg-type]
