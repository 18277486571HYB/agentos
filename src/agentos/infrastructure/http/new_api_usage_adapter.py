"""New API 用量子适配器：只转换计量格式，不参与账本事务。"""

from __future__ import annotations

from collections.abc import Mapping

from agentos.domain.loop import UsageMetrics, UsageOperation


def _token_count(value: object) -> int | None:
    """拒绝布尔、负数和隐式数值转换，避免错误计费。"""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


class NewApiUsageAdapter:
    """解析 New API 的 OpenAI 兼容 usage 字段。"""

    def extract_usage(
        self,
        response: Mapping[str, object],
        *,
        operation: UsageOperation = UsageOperation.CHAT,
    ) -> UsageMetrics | None:
        raw = response.get("usage")
        if not isinstance(raw, Mapping):
            return None

        input_tokens = _token_count(raw.get("prompt_tokens", raw.get("input_tokens")))
        output_tokens = _token_count(raw.get("completion_tokens", raw.get("output_tokens")))
        total_tokens = _token_count(raw.get("total_tokens"))
        details = raw.get("prompt_tokens_details", raw.get("input_tokens_details"))
        cached_tokens = (
            _token_count(details.get("cached_tokens")) if isinstance(details, Mapping) else None
        )

        if total_tokens is None and input_tokens is not None and output_tokens is not None:
            total_tokens = input_tokens + output_tokens
        if all(
            value is None for value in (input_tokens, output_tokens, total_tokens, cached_tokens)
        ):
            return None

        return UsageMetrics(
            provider="new_api",
            operation=operation,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            cached_input_tokens=cached_tokens,
        )
