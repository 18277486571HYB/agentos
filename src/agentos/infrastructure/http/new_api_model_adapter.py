"""OpenAI-compatible chat adapter for New API."""

from __future__ import annotations

import base64
import json
import logging
import uuid
from collections.abc import AsyncIterator
from typing import Any

from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import (
    DeltaCallback,
    ModelMessage,
    ModelResponse,
    ToolCall,
    UsageMetrics,
    UsageOperation,
)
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
            body, request_id = await self._client.post_json(
                "/chat/completions", payload, operation_id=operation_id
            )
        except NewApiError as exc:
            LOGGER.warning("New API chat request failed", extra={"operation_id": operation_id})
            raise ExternalDependencyError(
                "new_api",
                operation_id,
                retryable=exc.retryable,
                status_code=exc.status_code or None,
            ) from exc
        return self._parse_response(
            body,
            operation_id=operation_id,
            usage=self._usage_adapter.extract_usage(body, operation=UsageOperation.CHAT),
            request_id=request_id,
        )

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
    ) -> AsyncIterator[str]:
        """兼容旧调用方的文本流接口，逐个返回 content delta。"""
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
                status_code=exc.status_code or None,
            ) from exc

    async def stream_complete_response(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        on_delta: DeltaCallback | None = None,
    ) -> ModelResponse:
        """聚合流式文本和 tool-call delta，直到得到完整 ModelResponse。"""
        operation_id = str(uuid.uuid4())
        payload = self._build_payload(
            messages=messages,
            tools=tools,
            model_config=model_config,
            stream=True,
        )
        content_parts: list[str] = []
        reasoning_parts: list[str] = []
        calls: dict[int, dict[str, Any]] = {}
        finish_reason = "stop"
        native_finish_reason: str | None = None
        usage_body: dict[str, Any] | None = None
        metadata: dict[str, Any] = {}
        captured_request_id: str | None = None

        def _capture_headers(headers: dict[str, str]) -> None:
            nonlocal captured_request_id
            for key, value in headers.items():
                if key.lower() == "x-oneapi-request-id" and value.strip():
                    captured_request_id = value.strip()
                    break

        try:
            async for chunk in self._client.stream_sse(
                "/chat/completions",
                payload,
                operation_id=operation_id,
                on_response_headers=_capture_headers,
            ):
                for key in ("id", "model", "system_fingerprint"):
                    if chunk.get(key) is not None:
                        metadata[key] = chunk[key]
                choices = chunk.get("choices")
                choice = choices[0] if isinstance(choices, list) and choices else None
                if not isinstance(choice, dict):
                    if isinstance(chunk.get("usage"), dict):
                        usage_body = chunk
                    continue
                delta = choice.get("delta")
                if isinstance(delta, dict):
                    text = delta.get("content")
                    if isinstance(text, str):
                        content_parts.append(text)
                        if text and on_delta is not None:
                            await on_delta("content", text)
                    reasoning = delta.get("reasoning_content")
                    if isinstance(reasoning, str):
                        reasoning_parts.append(reasoning)
                        if reasoning and on_delta is not None:
                            await on_delta("reasoning", reasoning)
                    raw_calls = delta.get("tool_calls")
                    if isinstance(raw_calls, list):
                        for raw_call in raw_calls:
                            self._merge_stream_tool_call(calls, raw_call)
                raw_finish = choice.get("finish_reason")
                if raw_finish:
                    finish_reason = str(raw_finish)
                raw_native = choice.get("native_finish_reason")
                if raw_native:
                    native_finish_reason = str(raw_native)
                if isinstance(chunk.get("usage"), dict):
                    usage_body = chunk
        except NewApiError as exc:
            LOGGER.warning("New API chat stream failed", extra={"operation_id": operation_id})
            raise ExternalDependencyError(
                "new_api_stream",
                operation_id,
                retryable=exc.retryable,
                status_code=exc.status_code or None,
            ) from exc
        raw_calls = [calls[index] for index in sorted(calls)]
        parsed_calls = tuple(
            self._parse_tool_call(item) for item in raw_calls if isinstance(item, dict)
        )
        usage = (
            self._usage_adapter.extract_usage(usage_body, operation=UsageOperation.CHAT)
            if usage_body is not None
            else None
        )
        if captured_request_id is not None:
            metadata["request_id"] = captured_request_id
        return ModelResponse(
            content="".join(content_parts),
            tool_calls=parsed_calls,
            finish_reason=finish_reason,
            usage=usage,
            reasoning_content="".join(reasoning_parts) or None,
            native_finish_reason=native_finish_reason,
            metadata=metadata,
        )

    @staticmethod
    def _merge_stream_tool_call(calls: dict[int, dict[str, Any]], raw_call: Any) -> None:
        if not isinstance(raw_call, dict):
            return
        raw_index = raw_call.get("index", len(calls))
        try:
            index = int(raw_index)
        except (TypeError, ValueError):
            index = len(calls)
        current = calls.setdefault(
            index,
            {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
        )
        if isinstance(raw_call.get("id"), str):
            current["id"] = current.get("id", "") or raw_call["id"]
        if isinstance(raw_call.get("type"), str):
            current["type"] = raw_call["type"]
        function = raw_call.get("function")
        if not isinstance(function, dict):
            return
        current_function = current["function"]
        name = function.get("name")
        if isinstance(name, str):
            current_function["name"] += name
        arguments = function.get("arguments")
        if isinstance(arguments, str):
            current_function["arguments"] += arguments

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
        }
        if message.images:
            # 多模态消息：文本 + image_url 内容块。channels 不支持时会返回 4xx，
            # 由上层去掉附件重试，并提示模型改用 document.read_attachment。
            parts: list[dict[str, Any]] = []
            if message.content:
                parts.append({"type": "text", "text": message.content})
            for image in message.images:
                encoded = base64.b64encode(image.content).decode("ascii")
                parts.append(
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:{image.mime_type};base64,{encoded}"},
                    }
                )
            result["content"] = parts
        else:
            result["content"] = message.content
        if message.tool_call_id:
            result["tool_call_id"] = message.tool_call_id
        if message.tool_calls:
            result["tool_calls"] = [
                {
                    "id": call.id,
                    "type": call.call_type,
                    "function": {
                        "name": call.tool_name,
                        "arguments": call.arguments_text(),
                    },
                }
                for call in message.tool_calls
            ]
        if message.reasoning_content:
            result["reasoning_content"] = message.reasoning_content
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
        request_id: str | None = None,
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
        native_finish_reason = choices[0].get("native_finish_reason")
        metadata: dict[str, Any] = {}
        for key in ("id", "model", "system_fingerprint"):
            if key in body and body[key] is not None:
                metadata[key] = body[key]
        if request_id is not None:
            metadata["request_id"] = request_id
        return ModelResponse(
            content=cls._content_text(message.get("content")),
            tool_calls=tool_calls,
            finish_reason=str(finish_reason or "stop"),
            usage=usage,
            reasoning_content=cls._reasoning_text(message),
            native_finish_reason=(
                str(native_finish_reason) if native_finish_reason is not None else None
            ),
            metadata=metadata,
        )

    @staticmethod
    def _reasoning_text(message: dict[str, Any]) -> str | None:
        for key in ("reasoning_content", "reasoning"):
            value = message.get(key)
            if isinstance(value, str) and value:
                return value
        return None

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
        arguments_json: str | None = raw_args if isinstance(raw_args, str) else None
        if isinstance(raw_args, str):
            try:
                args = json.loads(raw_args)
            except json.JSONDecodeError:
                LOGGER.warning(
                    "New API returned invalid tool arguments JSON",
                    extra={"tool_name": function.get("name", function.get("tool_name", ""))},
                )
                args = {}
        else:
            args = raw_args
        if not isinstance(args, dict):
            args = {}
        return ToolCall(
            id=str(item.get("id") or uuid.uuid4()),
            tool_name=str(function.get("name", function.get("tool_name", ""))),
            args=args,
            call_type=str(item.get("type", "function")),
            arguments_json=arguments_json,
        )
