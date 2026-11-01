"""商业级运行参数上限：LoopConfig 与 Session DTO 的边界校验。"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentos.domain.loop import (
    MAX_CONTEXT_RECENT_WINDOW,
    MAX_CONTEXT_RETRIEVAL_TOP_K,
    MAX_CONTEXT_SUMMARY_CHARS,
    MAX_CONTEXT_SUMMARY_TOKENS,
    MAX_CONTEXT_WINDOW_TOKENS,
    MAX_REPEAT_TOOL_CALL_THRESHOLD,
    MAX_STEPS_LIMIT,
    MAX_TOKENS_PER_STEP_LIMIT,
    MAX_TOOL_TIMEOUT_SECONDS,
    LoopConfig,
)
from agentos.interface.dto import (
    MAX_INSTRUCTIONS_CHARS,
    MAX_SESSION_TITLE_CHARS,
    MAX_SESSION_TOOL_NAMES,
    CreateSessionRequest,
    UpdateSessionConfigRequest,
)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_steps", MAX_STEPS_LIMIT + 1),
        ("max_tokens_per_step", MAX_TOKENS_PER_STEP_LIMIT + 1),
        ("tool_timeout_seconds", MAX_TOOL_TIMEOUT_SECONDS + 1),
        ("context_window_tokens", MAX_CONTEXT_WINDOW_TOKENS + 1),
        ("context_summary_max_chars", MAX_CONTEXT_SUMMARY_CHARS + 1),
        ("context_summary_max_tokens", MAX_CONTEXT_SUMMARY_TOKENS + 1),
        ("context_retrieval_top_k", MAX_CONTEXT_RETRIEVAL_TOP_K + 1),
        ("context_recent_window", MAX_CONTEXT_RECENT_WINDOW + 1),
        ("repeat_tool_call_threshold", MAX_REPEAT_TOOL_CALL_THRESHOLD + 1),
    ],
)
def test_loop_config_rejects_value_over_commercial_limit(field: str, value: int) -> None:
    """越过上限的配置在领域层就被拒绝，不能等到运行时才放大成本。"""
    with pytest.raises(ValueError):
        LoopConfig(**{field: value})


@pytest.mark.parametrize(
    ("field", "value", "extra"),
    [
        ("max_steps", MAX_STEPS_LIMIT, {}),
        (
            "max_tokens_per_step",
            MAX_TOKENS_PER_STEP_LIMIT,
            {"context_output_reserve_tokens": MAX_TOKENS_PER_STEP_LIMIT},
        ),
        ("tool_timeout_seconds", MAX_TOOL_TIMEOUT_SECONDS, {}),
        ("context_retrieval_top_k", MAX_CONTEXT_RETRIEVAL_TOP_K, {}),
    ],
)
def test_loop_config_accepts_value_at_limit(field: str, value: int, extra: dict[str, int]) -> None:
    """上限值本身合法，避免把有效配置误判为越界。"""
    config = LoopConfig(**{field: value}, **extra)
    assert getattr(config, field) == value


def test_create_session_rejects_oversized_instructions() -> None:
    with pytest.raises(ValidationError):
        CreateSessionRequest(instructions="x" * (MAX_INSTRUCTIONS_CHARS + 1))


def test_create_session_rejects_too_many_tool_names() -> None:
    with pytest.raises(ValidationError):
        CreateSessionRequest(tool_names=[f"tool.{i}" for i in range(MAX_SESSION_TOOL_NAMES + 1)])


def test_create_session_rejects_oversized_title() -> None:
    with pytest.raises(ValidationError):
        CreateSessionRequest(title="x" * (MAX_SESSION_TITLE_CHARS + 1))


def test_update_session_rejects_oversized_instructions() -> None:
    with pytest.raises(ValidationError):
        UpdateSessionConfigRequest(instructions="x" * (MAX_INSTRUCTIONS_CHARS + 1))
