"""HTTP adapter for the local AI Capability Platform.

The local AI platform currently exposes the Capability contract over HTTP at
``POST /internal/v1/execute``.  AgentOS still keeps the gRPC adapter for
deployments that expose ``CapabilityService`` on a gRPC endpoint, while this
adapter lets the real local worker use the service that is actually running.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx

from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import ModelMessage, ModelResponse, ToolCall
from agentos.runtime.model_gateway import ProviderAdapter

LOGGER = logging.getLogger(__name__)


class AIPlatformHttpProviderAdapter(ProviderAdapter):
    """Call the AI Capability Platform's synchronous and SSE HTTP APIs."""

    def __init__(
        self,
        base_url: str,
        platform_token: str,
        *,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 120.0,
        contract_version: str = "1.0",
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._platform_token = platform_token
        self._http_client = http_client
        self._timeout_seconds = timeout_seconds
        self._contract_version = contract_version

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
    ) -> ModelResponse:
        request_id = str(uuid.uuid4())
        payload = self._build_payload(
            messages=messages,
            tools=tools,
            model_config=model_config,
            request_id=request_id,
        )

        try:
            if self._http_client is None:
                async with httpx.AsyncClient() as client:
                    response = await client.post(
                        f"{self._base_url}/internal/v1/execute",
                        json=payload,
                        headers=self._headers(),
                        timeout=self._timeout_seconds,
                    )
            else:
                response = await self._http_client.post(
                    f"{self._base_url}/internal/v1/execute",
                    json=payload,
                    headers=self._headers(),
                    timeout=self._timeout_seconds,
                )
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPStatusError as exc:
            LOGGER.warning(
                "AI 中台 HTTP 调用失败",
                extra={
                    "endpoint": self._base_url,
                    "request_id": request_id,
                    "status_code": exc.response.status_code,
                },
            )
            raise ExternalDependencyError(
                service_name="ai_platform",
                operation_id=request_id,
                retryable=exc.response.status_code >= 500,
            ) from exc
        except (httpx.RequestError, ValueError) as exc:
            LOGGER.warning(
                "AI 中台 HTTP 调用异常",
                extra={"endpoint": self._base_url, "request_id": request_id},
            )
            raise ExternalDependencyError(
                service_name="ai_platform",
                operation_id=request_id,
                retryable=True,
            ) from exc

        return self._parse_response(body)

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
    ) -> AsyncIterator[str]:
        request_id = str(uuid.uuid4())
        payload = self._build_payload(
            messages=messages,
            tools=[],
            model_config={**model_config, "capability": "text.generate.stream"},
            request_id=request_id,
        )

        try:
            if self._http_client is None:
                async with httpx.AsyncClient() as client:
                    async with client.stream(
                        "POST",
                        f"{self._base_url}/internal/v1/execute/stream",
                        json=payload,
                        headers=self._headers(),
                        timeout=self._timeout_seconds,
                    ) as response:
                        response.raise_for_status()
                        async for line in response.aiter_lines():
                            text = self._parse_stream_line(line)
                            if text:
                                yield text
            else:
                async with self._http_client.stream(
                    "POST",
                    f"{self._base_url}/internal/v1/execute/stream",
                    json=payload,
                    headers=self._headers(),
                    timeout=self._timeout_seconds,
                ) as response:
                    response.raise_for_status()
                    async for line in response.aiter_lines():
                        text = self._parse_stream_line(line)
                        if text:
                            yield text
        except httpx.HTTPStatusError as exc:
            raise ExternalDependencyError(
                service_name="ai_platform_stream",
                operation_id=request_id,
                retryable=exc.response.status_code >= 500,
            ) from exc
        except httpx.RequestError as exc:
            raise ExternalDependencyError(
                service_name="ai_platform_stream",
                operation_id=request_id,
                retryable=True,
            ) from exc

    @staticmethod
    def _parse_stream_line(line: str) -> str | None:
        if not line.startswith("data:"):
            return None
        data = line[5:].strip()
        if not data or data == "[DONE]":
            return None
        try:
            chunk = json.loads(data)
        except json.JSONDecodeError:
            return None
        text = chunk.get("text") or chunk.get("content") or chunk.get("delta")
        return text if isinstance(text, str) and text else None

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._platform_token}",
            "Content-Type": "application/json",
        }

    def _build_payload(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        request_id: str,
    ) -> dict[str, Any]:
        model_name = str(model_config.get("model") or "")
        input_data: dict[str, Any] = {
            "messages": [
                {
                    "role": message.role.value,
                    "content": message.content,
                    **({"tool_call_id": message.tool_call_id} if message.tool_call_id else {}),
                }
                for message in messages
            ]
        }
        if tools:
            input_data["tools"] = [self._tool_to_payload(tool) for tool in tools]

        return {
            "request_id": request_id,
            "capability": str(model_config.get("capability") or "text.generate"),
            # The AI platform resolves the public model name (for example
            # ``deepseek``) to its configured provider model and key.
            "model": {"name": model_name} if model_name else {},
            "input": input_data,
            "metadata": {
                "contract_version": self._contract_version,
                "provider": model_config.get("provider", ""),
            },
        }

    @staticmethod
    def _tool_to_payload(tool: Any) -> dict[str, Any]:
        if isinstance(tool, dict):
            return tool
        return {
            "name": getattr(tool, "name", ""),
            "description": getattr(tool, "description", ""),
            "input_schema": getattr(tool, "input_schema", {}),
        }

    @staticmethod
    def _parse_response(body: Any) -> ModelResponse:
        if not isinstance(body, dict):
            raise ExternalDependencyError(
                service_name="ai_platform",
                retryable=False,
            )

        raw_tool_calls = body.get("tool_calls", [])
        tool_calls = tuple(
            AIPlatformHttpProviderAdapter._parse_tool_call(item)
            for item in raw_tool_calls
            if isinstance(item, dict)
        )
        return ModelResponse(
            content=str(body.get("text", body.get("content", ""))),
            tool_calls=tool_calls,
            finish_reason=str(body.get("finish_reason", "stop")),
        )

    @staticmethod
    def _parse_tool_call(item: dict[str, Any]) -> ToolCall:
        raw_args = item.get("arguments", item.get("args", {}))
        args = raw_args if isinstance(raw_args, dict) else {}
        return ToolCall(
            id=str(item.get("id", uuid.uuid4())),
            tool_name=str(item.get("name", item.get("tool_name", ""))),
            args=args,
        )
