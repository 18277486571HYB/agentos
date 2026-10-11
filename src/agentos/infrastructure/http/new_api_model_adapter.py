"""OpenAI-compatible chat adapter for New API."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import AsyncIterator
from typing import Any

from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import ModelMessage, ModelResponse, ToolCall, UsageMetrics, UsageOperation
from agentos.infrastructure.ai.adapter import AIUsageAdapter
from agentos.infrastructure.http.new_api_client import NewApiClient, NewApiError
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter
from agentos.runtime.model_gateway import ProviderAdapter

LOGGER = logging.getLogger(__name__)


class NewApiModelAdapter(ProviderAdapter):
    """Translate AgentOS model calls to New API chat completions."""

    def __init__(
        self,
        client: NewApiClient,
        *,
        usage_adapter: AIUsageAdapter | None = None,
    ) -> None:
        self._client = client
        self._usage_adapter = usage_adapter if usage_adapter is not None else NewApiUsageAdapter()

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
    ) -> ModelResponse:
        operation_id = str(uuid.uuid4())
        payload = self._build_payload(
            messages=messages,
            tools=tools,
            model_config=model_config,
            stream=False,
        )
        try:
            body = await self._client.post_json(
                "/chat/completions", payload, operation_id=operation_id
            )
        except NewApiError as exc:
            LOGGER.warning("New API chat request failed", extra={"operation_id": operation_id})
            raise ExternalDependencyError(
                "new_api",
                operation_id,
                retryable=exc.retryable,
            ) from exc
        return self._parse_response(
            body,
            operation_id=operation_id,
            usage=self._usage_adapter.extract_usage(body, operation=UsageOperation.CHAT),
        )

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
    ) -> AsyncIterator[str]:
        operation_id = str(uuid.uuid4())
        payload = self._build_payload(
            messages=messages,
            tools=[],
            model_config=model_config,
            stream=True,
        )
        try:
            async for chunk in self._client.stream_sse(
                "/chat/completions", payload, operation_id=operation_id
            ):
                choices = chunk.get("choices")
                if not isinstance(choices, list) or not choices:
                    continue
                choice = choices[0]
                if not isinstance(choice, dict):
                    continue
                delta = choice.get("delta")
                if not isinstance(delta, dict):
                    continue
                content = delta.get("content")
                if isinstance(content, str) and content:
                    yield content
        except NewApiError as exc:
            LOGGER.warning("New API chat stream failed", extra={"operation_id": operation_id})
            raise ExternalDependencyError(
                "new_api_stream",
                operation_id,
                retryable=exc.retryable,
            ) from exc

    @classmethod
    def _build_payload(
        cls,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        stream: bool,
    ) -> dict[str, Any]:
        model = str(model_config.get("model", "")).strip()
        if not model:
            raise ValueError("model_config.model must not be empty")
        payload: dict[str, Any] = {
            "model": model,
            "messages": [cls._message_to_payload(message) for message in messages],
            "stream": stream,
        }
        if tools:
            payload["tools"] = [cls._tool_to_payload(tool) for tool in tools]
        for name in (
            "temperature",
            "top_p",
            "max_tokens",
            "max_completion_tokens",
            "frequency_penalty",
            "presence_penalty",
            "response_format",
            "tool_choice",
            "parallel_tool_calls",
        ):
            if name in model_config:
                payload[name] = model_config[name]
        return payload

    @staticmethod
    def _message_to_payload(message: ModelMessage) -> dict[str, Any]:
        result: dict[str, Any] = {
            "role": message.role.value,
            "content": message.content,
        }
        if message.tool_call_id:
            result["tool_call_id"] = message.tool_call_id
        return result

    @staticmethod
    def _tool_to_payload(tool: Any) -> dict[str, Any]:
        if isinstance(tool, dict):
            if tool.get("type") == "function":
                return tool
            if "parameters" in tool:
                return {"type": "function", "function": tool}
            return tool
        return {
            "type": "function",
            "function": {
                "name": getattr(tool, "name", ""),
                "description": getattr(tool, "description", ""),
                "parameters": getattr(tool, "input_schema", {}),
            },
        }

    @classmethod
    def _parse_response(
        cls,
        body: dict[str, Any],
        *,
        operation_id: str,
        usage: UsageMetrics | None = None,
    ) -> ModelResponse:
        choices = body.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            raise ExternalDependencyError("new_api", operation_id, retryable=False)
        message = choices[0].get("message")
        if not isinstance(message, dict):
            raise ExternalDependencyError("new_api", operation_id, retryable=False)
        raw_calls = message.get("tool_calls") or []
        if not isinstance(raw_calls, list):
            raw_calls = []
        tool_calls = tuple(
            cls._parse_tool_call(item) for item in raw_calls if isinstance(item, dict)
        )
        finish_reason = choices[0].get("finish_reason", "stop")
        return ModelResponse(
            content=cls._content_text(message.get("content")),
            tool_calls=tool_calls,
            finish_reason=str(finish_reason or "stop"),
            usage=usage,
        )

    @staticmethod
    def _content_text(value: Any) -> str:
        if isinstance(value, str):
            return value
        if isinstance(value, list):
            parts = [item.get("text", "") for item in value if isinstance(item, dict)]
            return "".join(part for part in parts if isinstance(part, str))
        return ""

    @staticmethod
    def _parse_tool_call(item: dict[str, Any]) -> ToolCall:
        function = item.get("function")
        if not isinstance(function, dict):
            function = item
        raw_args = function.get("arguments", function.get("args", {}))
        if isinstance(raw_args, str):
            try:
                args = json.loads(raw_args)
            except json.JSONDecodeError:
                args = {}
        else:
            args = raw_args
        if not isinstance(args, dict):
            args = {}
        return ToolCall(
            id=str(item.get("id") or uuid.uuid4()),
            tool_name=str(function.get("name", function.get("tool_name", ""))),
            args=args,
        )
