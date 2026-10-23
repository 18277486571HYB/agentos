"""Context compressor backed by New API chat completions."""

from __future__ import annotations

import asyncio
import logging
import uuid

from agentos.application.ports.context_compressor import CompressionOutcome
from agentos.domain.context_summary import (
    FORMAT_GUIDE,
    ContextSummaryFormatError,
    validate_summary,
)
from agentos.domain.errors import ContextCompressionError
from agentos.domain.loop import ModelMessage, UsageMetrics, UsageOperation
from agentos.infrastructure.ai.adapter import AIUsageAdapter
from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError
from agentos.infrastructure.http.new_api_model_adapter import NewApiModelAdapter
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter

LOGGER = logging.getLogger(__name__)

_COMPRESS_SYSTEM_PROMPT = (
    "You are a context compactor. Rewrite the conversation history below as a "
    "durable semantic summary that a later assistant turn can rely on without "
    "seeing the original messages.\n"
    "Preserve, verbatim where they appear: task_id, run_id, tool_call_id, "
    "attachment_id, artifact_id, session identifiers, every file name, every "
    "number, every decision, every tool outcome, every error, every unresolved "
    "question, and the next action the assistant was about to take.\n"
    "Do not invent facts. If something is unknown, say it is unknown.\n"
    "\n"
    f"{FORMAT_GUIDE}\n"
)

_RETRY_NOTE = (
    "\n上一次输出未通过校验：{reason}。请严格按上述分节格式重新生成，"
    "不要解释，不要重复错误。"
)

_DEFAULT_RETRY_BASE_DELAY_SECONDS = 1.0


class NewApiContextCompressor:
    """Compress conversation history with New API chat completions."""

    def __init__(
        self,
        client: NewApiClient,
        *,
        model: str,
        usage_adapter: AIUsageAdapter | None = None,
        max_attempts: int = 3,
        retry_base_delay_seconds: float = _DEFAULT_RETRY_BASE_DELAY_SECONDS,
    ) -> None:
        self._client = client
        self._model = model
        self._usage_adapter = usage_adapter if usage_adapter is not None else NewApiUsageAdapter()
        self._max_attempts = max(1, max_attempts)
        self._retry_base_delay_seconds = max(0.0, retry_base_delay_seconds)

    @property
    def model(self) -> str:
        """实际用于摘要的模型标识，写入 compaction 事件供审计。"""
        return self._model

    async def compress(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
        max_chars: int,
        max_tokens: int,
        max_attempts: int = 3,
    ) -> CompressionOutcome:
        del tenant_id
        attempts_allowed = max(1, min(self._max_attempts, max_attempts))
        last_reason = ""
        last_usage: UsageMetrics | None = None

        for attempt in range(1, attempts_allowed + 1):
            payload = self._payload(messages, max_tokens=max_tokens, retry_reason=last_reason)
            operation_id = str(uuid.uuid4())
            try:
                body, _ = await self._client.post_json(
                    "/chat/completions", payload, operation_id=operation_id
                )
            except NewApiError as exc:
                LOGGER.warning(
                    "New API context compression request failed",
                    extra={"operation_id": operation_id, "attempt": attempt},
                )
                if exc.retryable and attempt < attempts_allowed:
                    await self._sleep_before_retry(attempt)
                    continue
                raise ContextCompressionError(
                    "摘要请求失败",
                    stage="summarize",
                    attempts=attempt,
                    retryable=exc.retryable,
                ) from exc

            last_usage = self._usage_adapter.extract_usage(
                body,
                operation=UsageOperation.CONTEXT_COMPRESSION,
            )
            try:
                summary = validate_summary(self._summary_text(body), max_chars=max_chars)
            except ContextSummaryFormatError as exc:
                last_reason = str(exc)
                LOGGER.warning(
                    "上下文摘要未通过校验",
                    extra={"operation_id": operation_id, "attempt": attempt, "reason": last_reason},
                )
                if attempt < attempts_allowed:
                    continue
                raise ContextCompressionError(
                    f"摘要未通过校验：{last_reason}",
                    stage="summarize",
                    attempts=attempt,
                ) from exc
            return CompressionOutcome(summary=summary, attempts=attempt, usage=last_usage)

        # 循环体里每条路径都会 return 或 raise；保留兜底分支让类型检查闭合。
        raise ContextCompressionError(
            f"摘要未通过校验：{last_reason or '未知原因'}",
            stage="summarize",
            attempts=attempts_allowed,
        )

    def _payload(
        self,
        messages: list[ModelMessage],
        *,
        max_tokens: int,
        retry_reason: str,
    ) -> dict[str, object]:
        system_prompt = _COMPRESS_SYSTEM_PROMPT
        if retry_reason:
            system_prompt += _RETRY_NOTE.format(reason=retry_reason)
        return {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                *[NewApiModelAdapter._message_to_payload(message) for message in messages],
            ],
            "temperature": 0,
            # 硬输出上限：摘要自己不加限制会膨胀成第二份上下文。
            "max_tokens": max_tokens,
        }

    @staticmethod
    def _summary_text(body: dict[str, object]) -> str:
        choices = body.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise ContextSummaryFormatError("上游返回结构非法")
        choice = choices[0]
        # 被输出长度截断的摘要没有覆盖完整历史，不能当摘要用。
        if choice.get("finish_reason") == "length":
            raise ContextSummaryFormatError("摘要被输出长度截断")
        message = choice.get("message")
        if not isinstance(message, dict):
            raise ContextSummaryFormatError("上游返回消息结构非法")
        return NewApiModelAdapter._content_text(message.get("content"))

    async def _sleep_before_retry(self, attempt: int) -> None:
        await asyncio.sleep(self._retry_base_delay_seconds * (2 ** (attempt - 1)))
