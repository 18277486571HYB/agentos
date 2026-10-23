from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from agentos.application.ports.context_compressor import ContextCompressorError
from agentos.application.ports.embedding import EmbeddingError
from agentos.application.ports.reranker import RerankerError
from agentos.bootstrap.config import AppConfig
from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import MessageRole, ModelMessage, ToolCall, UsageOperation
from agentos.infrastructure.ai.factory import (
    AIAdapterFactory,
    DefaultReranker,
    build_ai_adapter,
)
from agentos.infrastructure.http.new_api_client import NewApiClient
from agentos.infrastructure.http.new_api_context_compressor import (
    NewApiContextCompressor,
)
from agentos.infrastructure.http.new_api_embedding_adapter import NewApiEmbeddingAdapter
from agentos.infrastructure.http.new_api_model_adapter import NewApiModelAdapter
from agentos.infrastructure.http.new_api_reranker_adapter import NewApiRerankerAdapter
from agentos.infrastructure.http.new_api_usage_adapter import NewApiUsageAdapter

SECRET = "new-api-test-secret"


def _client(
    handler: httpx.AsyncBaseTransport | httpx.AsyncHTTPTransport,
) -> tuple[httpx.AsyncClient, NewApiClient]:
    http_client = httpx.AsyncClient(transport=handler)
    return http_client, NewApiClient(
        base_url="http://new-api.test/v1",
        api_key=SECRET,
        http_client=http_client,
    )


def _json_handler(payload: dict[str, Any], status_code: int = 200) -> httpx.MockTransport:
    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.startswith("/v1/")
        assert request.headers["authorization"] == f"Bearer {SECRET}"
        return httpx.Response(status_code, json=payload, request=request)

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_new_api_model_adapter_translates_chat_and_tool_calls() -> None:
    captured: dict[str, Any] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": "I will call the tool.",
                            "tool_calls": [
                                {
                                    "id": "call-1",
                                    "function": {
                                        "name": "lookup",
                                        "arguments": '{"city":"Shanghai"}',
                                    },
                                }
                            ],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
                "usage": {
                    "prompt_tokens": 7,
                    "completion_tokens": 2,
                    "total_tokens": 9,
                },
            },
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        response = await NewApiModelAdapter(client).complete(
            messages=[ModelMessage(role=MessageRole.USER, content="Where am I?")],
            tools=[
                {
                    "name": "lookup",
                    "description": "Look up a city",
                    "parameters": {"type": "object"},
                }
            ],
            model_config={
                "model": "codex/deepseek-flash",
                "temperature": 0,
                "max_tokens": 100,
            },
        )
    finally:
        await http_client.aclose()

    assert captured["model"] == "codex/deepseek-flash"
    assert captured["stream"] is False
    assert captured["messages"] == [{"role": "user", "content": "Where am I?"}]
    assert captured["tools"][0]["type"] == "function"
    assert response.content == "I will call the tool."
    assert response.finish_reason == "tool_calls"
    assert response.tool_calls[0].tool_name == "lookup"
    assert response.tool_calls[0].args == {"city": "Shanghai"}
    assert response.usage is not None
    assert response.usage.provider == "new_api"
    assert response.usage.operation is UsageOperation.CHAT
    assert response.usage.input_tokens == 7
    assert response.usage.output_tokens == 2
    assert response.usage.total_tokens == 9


@pytest.mark.asyncio
async def test_new_api_model_adapter_replays_assistant_tool_calls_losslessly() -> None:
    captured: dict[str, Any] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "id": "resp-1",
                "model": "deepseek-flash",
                "choices": [
                    {
                        "message": {
                            "content": "",
                            "reasoning_content": "selecting lookup",
                            "tool_calls": [
                                {
                                    "id": "call-1",
                                    "type": "function",
                                    "function": {
                                        "name": "lookup",
                                        "arguments": '{"city":"Shanghai"}',
                                    },
                                }
                            ],
                        },
                        "finish_reason": "tool_calls",
                        "native_finish_reason": "tool_calls",
                    }
                ],
            },
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        response = await NewApiModelAdapter(client).complete(
            messages=[
                ModelMessage(
                    role=MessageRole.ASSISTANT,
                    content="",
                    tool_calls=(
                        ToolCall(
                            id="call-0",
                            tool_name="lookup",
                            args={"city": "Beijing"},
                        ),
                    ),
                ),
                ModelMessage(
                    role=MessageRole.TOOL,
                    content="Beijing result",
                    tool_call_id="call-0",
                ),
            ],
            tools=[],
            model_config={"model": "codex/deepseek-flash"},
        )
    finally:
        await http_client.aclose()

    assert captured["messages"][0]["tool_calls"][0] == {
        "id": "call-0",
        "type": "function",
        "function": {"name": "lookup", "arguments": '{"city":"Beijing"}'},
    }
    assert captured["messages"][1] == {
        "role": "tool",
        "content": "Beijing result",
        "tool_call_id": "call-0",
    }
    assert response.tool_calls[0].arguments_json == '{"city":"Shanghai"}'
    assert response.reasoning_content == "selecting lookup"
    assert response.native_finish_reason == "tool_calls"
    assert response.metadata == {"id": "resp-1", "model": "deepseek-flash"}


@pytest.mark.asyncio
async def test_new_api_model_adapter_aggregates_streamed_parallel_tool_calls() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        del request
        chunks = (
            b"".join(
                b"data: " + json.dumps(chunk).encode() + b"\n\n"
                for chunk in [
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "id": "call-a",
                                            "function": {
                                                "name": "lookup",
                                                "arguments": '{"city":',
                                            },
                                        }
                                    ]
                                }
                            }
                        ]
                    },
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 1,
                                            "id": "call-b",
                                            "function": {
                                                "name": "time",
                                                "arguments": "{}",
                                            },
                                        }
                                    ]
                                }
                            }
                        ]
                    },
                    {
                        "choices": [
                            {
                                "delta": {
                                    "tool_calls": [
                                        {
                                            "index": 0,
                                            "function": {"arguments": '"Shanghai"}'},
                                        }
                                    ]
                                },
                                "finish_reason": "tool_calls",
                            }
                        ]
                    },
                ]
            )
            + b"data: [DONE]\n\n"
        )
        return httpx.Response(
            200,
            content=chunks,
            headers={"content-type": "text/event-stream"},
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        response = await NewApiModelAdapter(client).stream_complete_response(
            messages=[ModelMessage(role=MessageRole.USER, content="lookup")],
            tools=[{"name": "lookup"}, {"name": "time"}],
            model_config={"model": "codex/deepseek-flash"},
        )
    finally:
        await http_client.aclose()

    assert [call.id for call in response.tool_calls] == ["call-a", "call-b"]
    assert response.tool_calls[0].tool_name == "lookup"
    assert response.tool_calls[0].args == {"city": "Shanghai"}
    assert response.tool_calls[1].tool_name == "time"
    assert response.tool_calls[1].args == {}
    assert response.finish_reason == "tool_calls"
    usage = NewApiUsageAdapter().extract_usage(
        {"usage": {"total_tokens": 9}},
        operation=UsageOperation.CHAT,
    )

    assert usage is not None
    assert usage.provider == "new_api"
    assert usage.input_tokens is None
    assert usage.output_tokens is None
    assert usage.total_tokens == 9


def test_new_api_usage_adapter_derives_total_tokens() -> None:
    usage = NewApiUsageAdapter().extract_usage(
        {"usage": {"prompt_tokens": 4, "completion_tokens": 3}},
    )

    assert usage is not None
    assert usage.total_tokens == 7


@pytest.mark.asyncio
async def test_new_api_model_adapter_without_usage_keeps_usage_unknown() -> None:
    transport = _json_handler({"choices": [{"message": {"content": "ok", "tool_calls": None}}]})
    http_client, client = _client(transport)
    try:
        response = await NewApiModelAdapter(client).complete(
            messages=[],
            tools=[],
            model_config={"model": "codex/deepseek-flash"},
        )
    finally:
        await http_client.aclose()

    assert response.usage is None


@pytest.mark.asyncio
async def test_new_api_model_adapter_streams_sse_until_done() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=(
                b'data: {"choices":[{"delta":{"content":"Hello"}}]}\n\n'
                b'data: {"choices":[{"delta":{"content":" world"}}]}\n\n'
                b"data: [DONE]\n\n"
            ),
            headers={"content-type": "text/event-stream"},
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        chunks: list[str] = []
        async for chunk in NewApiModelAdapter(client).stream_complete(
            messages=[ModelMessage(role=MessageRole.USER, content="Hi")],
            model_config={"model": "codex/deepseek-flash"},
        ):
            chunks.append(chunk)
    finally:
        await http_client.aclose()

    assert chunks == ["Hello", " world"]


@pytest.mark.asyncio
async def test_new_api_embedding_adapter_orders_vectors_by_index() -> None:
    transport = _json_handler(
        {
            "data": [
                {"index": 1, "embedding": [2, 3]},
                {"index": 0, "embedding": [0, 1]},
            ],
            "usage": {"prompt_tokens": 12, "total_tokens": 12},
        }
    )
    http_client, client = _client(transport)
    try:
        vectors, usage = await NewApiEmbeddingAdapter(
            client, model="embedding-v1"
        ).embed_batch_with_usage(["first", "second"])
    finally:
        await http_client.aclose()

    assert vectors == [[0.0, 1.0], [2.0, 3.0]]
    assert usage is not None
    assert usage.operation is UsageOperation.EMBEDDING
    assert usage.input_tokens == 12
    assert usage.output_tokens is None


@pytest.mark.asyncio
async def test_new_api_reranker_parses_new_api_relevance_score() -> None:
    transport = _json_handler(
        {
            "results": [
                {"index": 1, "relevance_score": 0.95},
                {"index": 0, "relevance_score": 0.2},
            ],
            "usage": {"input_tokens": 10, "output_tokens": 3, "total_tokens": 13},
        }
    )
    http_client, client = _client(transport)
    try:
        results, usage = await NewApiRerankerAdapter(client, model="rerank-v1").rerank_with_usage(
            "query", ["first", "second"], top_k=2
        )
    finally:
        await http_client.aclose()

    assert [(item.index, item.score) for item in results] == [(1, 0.95), (0, 0.2)]
    assert usage is not None
    assert usage.operation is UsageOperation.RERANK
    assert usage.input_tokens == 10
    assert usage.output_tokens == 3


_VALID_SUMMARY = (
    "## 目标\n压缩历史\n"
    "## 关键事实\n用户做了一项决定\n"
    "## 工具与结果\n无工具调用\n"
    "## 错误与未解决\n无\n"
    "## 下一步\n继续\n"
)


@pytest.mark.asyncio
async def test_new_api_context_compressor_uses_chat_completion() -> None:
    captured: dict[str, Any] = {}

    async def handler(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {"message": {"content": _VALID_SUMMARY}, "finish_reason": "stop"}
                ],
                "usage": {"prompt_tokens": 15, "completion_tokens": 6, "total_tokens": 21},
            },
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        outcome = await NewApiContextCompressor(client, model="compress-v1").compress(
            [ModelMessage(role=MessageRole.USER, content="A decision was made.")],
            tenant_id="tenant-1",
            max_chars=2000,
            max_tokens=512,
        )
    finally:
        await http_client.aclose()

    assert outcome.summary == _VALID_SUMMARY.strip()
    assert outcome.attempts == 1
    usage = outcome.usage
    assert usage is not None
    assert usage.operation is UsageOperation.CONTEXT_COMPRESSION
    assert usage.input_tokens == 15
    assert usage.output_tokens == 6
    assert captured["model"] == "compress-v1"
    assert captured["temperature"] == 0
    assert captured["max_tokens"] == 512
    assert captured["messages"][1] == {
        "role": "user",
        "content": "A decision was made.",
    }


@pytest.mark.asyncio
async def test_context_compressor_retries_retryable_errors_then_succeeds() -> None:
    calls: list[int] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, json={"error": {"message": "slow down"}}, request=request)
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": _VALID_SUMMARY}, "finish_reason": "stop"}],
            },
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        outcome = await NewApiContextCompressor(
            client, model="compress-v1", retry_base_delay_seconds=0.0
        ).compress(
            [ModelMessage(role=MessageRole.USER, content="history")],
            tenant_id="tenant-1",
            max_chars=2000,
            max_tokens=512,
        )
    finally:
        await http_client.aclose()

    assert len(calls) == 2
    assert outcome.attempts == 2


@pytest.mark.asyncio
async def test_context_compressor_rejects_truncated_summary() -> None:
    calls: list[int] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": _VALID_SUMMARY}, "finish_reason": "length"}],
            },
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        with pytest.raises(ContextCompressorError) as raised:
            await NewApiContextCompressor(
                client,
                model="compress-v1",
                max_attempts=2,
                retry_base_delay_seconds=0.0,
            ).compress(
                [ModelMessage(role=MessageRole.USER, content="history")],
                tenant_id="tenant-1",
                max_chars=2000,
                max_tokens=512,
            )
    finally:
        await http_client.aclose()

    assert len(calls) == 2
    assert raised.value.stage == "summarize"
    assert raised.value.attempts == 2


@pytest.mark.asyncio
async def test_context_compressor_rejects_summary_missing_sections() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "一句话总结"}, "finish_reason": "stop"}]},
            request=request,
        )

    http_client, client = _client(httpx.MockTransport(handler))
    try:
        with pytest.raises(ContextCompressorError, match="缺少分节"):
            await NewApiContextCompressor(
                client, model="compress-v1", max_attempts=1
            ).compress(
                [ModelMessage(role=MessageRole.USER, content="history")],
                tenant_id="tenant-1",
                max_chars=2000,
                max_tokens=512,
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "retryable"),
    [(401, False), (403, False), (404, False), (429, True), (500, True)],
)
async def test_new_api_http_errors_preserve_retryability(
    status_code: int,
    retryable: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    transport = _json_handler(
        {"error": {"message": f"provider detail {SECRET}"}},
        status_code=status_code,
    )
    http_client, client = _client(transport)
    try:
        with pytest.raises(ExternalDependencyError) as raised:
            await NewApiModelAdapter(client).complete(
                messages=[],
                tools=[],
                model_config={"model": "codex/deepseek-flash"},
            )
    finally:
        await http_client.aclose()

    assert raised.value.retryable is retryable
    assert SECRET not in caplog.text
    assert SECRET not in str(raised.value)


@pytest.mark.asyncio
async def test_new_api_capability_errors_are_sanitized() -> None:
    transport = _json_handler({"error": {"message": "bad embedding"}}, status_code=503)
    http_client, client = _client(transport)
    try:
        with pytest.raises(EmbeddingError, match="request failed"):
            await NewApiEmbeddingAdapter(client, model="embedding-v1").embed("text")
        with pytest.raises(RerankerError, match="request failed"):
            await NewApiRerankerAdapter(client, model="rerank-v1").rerank(
                "query", ["candidate"], top_k=1
            )
        with pytest.raises(ContextCompressorError, match="摘要请求失败"):
            await NewApiContextCompressor(
                client, model="compress-v1", max_attempts=1
            ).compress(
                [],
                tenant_id="tenant-1",
                max_chars=2000,
                max_tokens=512,
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_new_api_client_rejects_empty_key() -> None:
    http_client = httpx.AsyncClient()
    try:
        with pytest.raises(ValueError, match="API key"):
            NewApiClient(
                base_url="http://new-api.test/v1",
                api_key=" ",
                http_client=http_client,
            )
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_factory_defaults_to_new_api_and_uses_default_reranker() -> None:
    http_client = httpx.AsyncClient(transport=_json_handler({}))
    try:
        bundle = build_ai_adapter(
            AppConfig(environment="test", new_api_api_key=SECRET),
            http_client=http_client,
        )
    finally:
        await http_client.aclose()

    assert bundle.name == "new_api"
    assert isinstance(bundle.reranker, DefaultReranker)
    assert isinstance(bundle.usage, NewApiUsageAdapter)


@pytest.mark.asyncio
async def test_factory_rejects_unregistered_adapter() -> None:
    factory = AIAdapterFactory()
    with pytest.raises(RuntimeError, match="未注册 AI 适配器"):
        factory.build(config=AppConfig(ai_adapter="missing"), http_client=object())
