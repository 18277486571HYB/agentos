from __future__ import annotations

from typing import Any

import httpx
import pytest

from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import MessageRole, ModelMessage
from agentos.infrastructure.http import ai_platform_adapter
from agentos.infrastructure.http.ai_platform_adapter import AIPlatformHttpProviderAdapter


class _FakeResponse:
    def __init__(self, payload: Any, status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            request = httpx.Request("POST", "http://ai-platform.test/internal/v1/execute")
            response = httpx.Response(self.status_code, request=request)
            raise httpx.HTTPStatusError("request failed", request=request, response=response)

    def json(self) -> Any:
        return self._payload


class _FakeAsyncClient:
    response: _FakeResponse
    requests: list[dict[str, Any]] = []

    def __init__(self, **_: Any) -> None:
        pass

    async def __aenter__(self) -> _FakeAsyncClient:
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None

    async def post(self, url: str, **kwargs: Any) -> _FakeResponse:
        self.requests.append({"url": url, **kwargs})
        return self.response


@pytest.fixture(autouse=True)
def _reset_fake_client() -> None:
    _FakeAsyncClient.requests = []


@pytest.mark.asyncio
async def test_complete_builds_platform_payload_and_parses_response(monkeypatch) -> None:
    _FakeAsyncClient.response = _FakeResponse(
        {
            "text": "hello from ai platform",
            "finish_reason": "stop",
            "tool_calls": [
                {"id": "call-1", "name": "search", "arguments": {"query": "agent"}}
            ],
        }
    )
    monkeypatch.setattr(ai_platform_adapter.httpx, "AsyncClient", _FakeAsyncClient)

    adapter = AIPlatformHttpProviderAdapter(
        "http://ai-platform.test/",
        "test-token",
    )
    response = await adapter.complete(
        messages=[
            ModelMessage(MessageRole.SYSTEM, "You are concise."),
            ModelMessage(MessageRole.USER, "Say hello."),
        ],
        tools=[
            {
                "name": "search",
                "description": "Search documents",
                "input_schema": {"type": "object"},
            }
        ],
        model_config={"model": "deepseek", "provider": "deepseek"},
    )

    request = _FakeAsyncClient.requests[0]
    assert request["url"] == "http://ai-platform.test/internal/v1/execute"
    assert request["headers"]["Authorization"] == "Bearer test-token"
    assert request["json"]["capability"] == "text.generate"
    assert request["json"]["model"] == {"name": "deepseek"}
    assert request["json"]["input"]["messages"][1] == {
        "role": "user",
        "content": "Say hello.",
    }
    assert request["json"]["input"]["tools"][0]["name"] == "search"
    assert response.content == "hello from ai platform"
    assert response.tool_calls[0].tool_name == "search"
    assert response.tool_calls[0].args == {"query": "agent"}


@pytest.mark.asyncio
async def test_complete_marks_server_errors_retryable(monkeypatch) -> None:
    _FakeAsyncClient.response = _FakeResponse({}, status_code=503)
    monkeypatch.setattr(ai_platform_adapter.httpx, "AsyncClient", _FakeAsyncClient)

    adapter = AIPlatformHttpProviderAdapter("http://ai-platform.test", "test-token")

    with pytest.raises(ExternalDependencyError) as exc_info:
        await adapter.complete(messages=[], tools=[], model_config={})

    assert exc_info.value.retryable is True


@pytest.mark.asyncio
async def test_complete_marks_client_errors_non_retryable(monkeypatch) -> None:
    _FakeAsyncClient.response = _FakeResponse({}, status_code=401)
    monkeypatch.setattr(ai_platform_adapter.httpx, "AsyncClient", _FakeAsyncClient)

    adapter = AIPlatformHttpProviderAdapter("http://ai-platform.test", "test-token")

    with pytest.raises(ExternalDependencyError) as exc_info:
        await adapter.complete(messages=[], tools=[], model_config={})

    assert exc_info.value.retryable is False
