"""Context compressor backed by New API chat completions."""

from __future__ import annotations

import logging
import uuid

from agentos.application.ports.context_compressor import ContextCompressorError
from agentos.domain.loop import ModelMessage, UsageMetrics, UsageOperation
from agentos.infrastructure.ai.adapter import AIUsageAdapter
from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError
from agentos.infrastructure.http.new_api_model_adapter import NewApiModelAdapter
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter

LOGGER = logging.getLogger(__name__)

_COMPRESS_SYSTEM_PROMPT = (
    "You are a context compactor. Summarize the conversation history below into a "
    "single, dense paragraph that preserves all key decisions, tool call outcomes, "
    "current execution state, and any open questions. Write in third person, past "
    "tense. Do not include role labels. Output only the summary text, nothing else."
)


class NewApiContextCompressor:
    """Compress conversation history with New API chat completions."""

    def __init__(
        self,
        client: NewApiClient,
        *,
        model: str,
        usage_adapter: AIUsageAdapter | None = None,
    ) -> None:
        self._client = client
        self._model = model
        self._usage_adapter = usage_adapter if usage_adapter is not None else NewApiUsageAdapter()

    async def compress(self, messages: list[ModelMessage], *, tenant_id: str) -> str:
        summary, _usage = await self.compress_with_usage(messages, tenant_id=tenant_id)
        return summary

    async def compress_with_usage(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
    ) -> tuple[str, UsageMetrics | None]:
        del tenant_id
        operation_id = str(uuid.uuid4())
        payload = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": _COMPRESS_SYSTEM_PROMPT},
                *[
                    {
                        "role": message.role.value,
                        "content": message.content,
                        **({"tool_call_id": message.tool_call_id} if message.tool_call_id else {}),
                    }
                    for message in messages
                ],
            ],
            "temperature": 0,
        }
        try:
            body = await self._client.post_json(
                "/chat/completions", payload, operation_id=operation_id
            )
        except NewApiError as exc:
            LOGGER.warning(
                "New API context compression failed",
                extra={"operation_id": operation_id},
            )
            raise ContextCompressorError("New API context compression failed") from exc

        choices = body.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise ContextCompressorError("New API returned an invalid compression response")
        message = choices[0].get("message")
        if not isinstance(message, dict):
            raise ContextCompressorError("New API returned an invalid compression message")
        content = NewApiModelAdapter._content_text(message.get("content")).strip()
        if not content:
            raise ContextCompressorError("New API returned an empty context summary")
        usage = self._usage_adapter.extract_usage(
            body,
            operation=UsageOperation.CONTEXT_COMPRESSION,
        )
        return content, usage
