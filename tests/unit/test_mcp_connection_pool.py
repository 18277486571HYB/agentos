"""McpConnectionPool 测试：连接复用、隔离、失效替换、上限与回收。

用真实 MCP 服务端 + 请求钩子统计 HTTP 请求，验证的是「复用后每次调用只发
一个 tools/call」这一事实，而不是 mock 出来的调用次数。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from agentos.application.ports.tool_executor import ToolExecutorError
from agentos.domain.loop import ToolCall
from agentos.infrastructure.mcp.pool import McpConnectionPool
from agentos.infrastructure.mcp.tool_executor import McpToolExecutor

ENDPOINT = "https://plugin.example.com/mcp"


def _build_mcp_app() -> tuple[Any, Any]:
    from mcp.server.lowlevel import Server
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
    from mcp.types import TextContent, Tool

    server: Any = Server("pool-probe")

    @server.list_tools()
    async def list_tools() -> list[Tool]:
        return [
            Tool(
                name="demo.echo",
                description="回显",
                inputSchema={"type": "object", "properties": {"text": {"type": "string"}}},
            )
        ]

    @server.call_tool(validate_input=False)
    async def call_tool(name: str, arguments: dict[str, Any]) -> list[Any]:
        return [TextContent(type="text", text=f"echo:{arguments.get('text')}")]

    manager = StreamableHTTPSessionManager(app=server, stateless=True)

    async def asgi(scope: Any, receive: Any, send: Any) -> None:
        await manager.handle_request(scope, receive, send)

    return manager, asgi


class _Recorder:
    """记录每个 HTTP 请求的 JSON-RPC 方法名。"""

    def __init__(self, asgi: Any) -> None:
        self.asgi = asgi
        self.methods: list[str] = []

    def factory(self) -> httpx.AsyncClient:
        async def hook(request: httpx.Request) -> None:
            try:
                payload = json.loads(request.content.decode("utf-8", "ignore"))
            except Exception:
                self.methods.append(f"{request.method}:<unparsed>")
                return
            items = payload if isinstance(payload, list) else [payload]
            self.methods.append(
                ",".join(str(item.get("method", "<response>")) for item in items)
            )

        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.asgi),
            base_url="http://test",
            event_hooks={"request": [hook]},
        )

    def count(self, method: str) -> int:
        return sum(
            1
            for item in self.methods
            for token in item.split(",")
            if token == method
        )

    def reset(self) -> None:
        self.methods.clear()


def _call(name: str = "demo.echo", text: str = "hi") -> ToolCall:
    return ToolCall(id=f"call-{text}", tool_name=name, args={"text": text})


async def _invoke(executor: McpToolExecutor, text: str = "hi") -> Any:
    return await executor.execute_endpoint(
        _call(text=text),
        endpoint=ENDPOINT,
        tenant_id="tenant-a",
        run_id="00000000-0000-0000-0000-000000000001",
        step_id="s-1",
        timeout_seconds=20,
    )


async def _with_app(fn: Any) -> Any:
    manager, asgi = _build_mcp_app()
    async with manager.run():
        return await fn(asgi)


@pytest.mark.asyncio
async def test_reuses_one_session_across_calls() -> None:
    """三次调用只握手一次；稳态每次只剩一个 tools/call。"""

    async def run(asgi: Any) -> tuple[int, int, list[dict[str, Any]], int, int]:
        recorder = _Recorder(asgi)
        pool = McpConnectionPool(client_factory=recorder.factory)
        executor = McpToolExecutor(pool=pool)
        outputs = []
        try:
            for i in range(3):
                result = await _invoke(executor, f"hi-{i}")
                outputs.append({"output": result.output, "error": result.error})
            live = pool.session_count
        finally:
            await pool.close()
        return (
            recorder.count("initialize"),
            recorder.count("tools/call"),
            outputs,
            live,
            pool.session_count,
        )

    inits, calls, outputs, live, after_close = await _with_app(run)

    assert inits == 1, "连接池应复用手握，不应每次初始化"
    assert calls == 3, "每次调用应只发一个 tools/call"
    assert [item["output"] for item in outputs] == ["echo:hi-0", "echo:hi-1", "echo:hi-2"]
    assert all(item["error"] is None for item in outputs)
    assert live == 1, "三次调用应对应同一个池内会话"
    assert after_close == 0, "close 后池内应为空"


@pytest.mark.asyncio
async def test_separate_sessions_for_different_headers() -> None:
    """不同凭据必须各自建连，不能共享会话。"""

    async def run(asgi: Any) -> tuple[int, int]:
        recorder = _Recorder(asgi)
        pool = McpConnectionPool(client_factory=recorder.factory)
        try:
            async with pool.session(ENDPOINT, {"Authorization": "Bearer a"}) as s1:
                async with pool.session(ENDPOINT, {"Authorization": "Bearer b"}) as s2:
                    assert s1 is not s2
            assert pool.session_count == 2
            return pool.session_count, recorder.count("initialize")
        finally:
            await pool.close()

    session_count, inits = await _with_app(run)
    assert session_count == 2
    assert inits == 2


@pytest.mark.asyncio
async def test_session_limit_is_enforced() -> None:
    async def run(asgi: Any) -> None:
        recorder = _Recorder(asgi)
        pool = McpConnectionPool(max_sessions=1, client_factory=recorder.factory)
        try:
            async with pool.session(ENDPOINT, {"Authorization": "Bearer a"}):
                with pytest.raises(ToolExecutorError, match="上限"):
                    async with pool.session(ENDPOINT, {"Authorization": "Bearer b"}):
                        pass
        finally:
            await pool.close()

    await _with_app(run)


@pytest.mark.asyncio
async def test_idle_session_is_evicted_and_recreated() -> None:
    async def run(asgi: Any) -> tuple[int, int]:
        recorder = _Recorder(asgi)
        pool = McpConnectionPool(idle_seconds=0.01, client_factory=recorder.factory)
        executor = McpToolExecutor(pool=pool)
        try:
            await _invoke(executor, "first")
            assert pool.session_count == 1
            await asyncio.sleep(0.05)  # 让会话进入空闲过期
            await _invoke(executor, "second")
            return pool.session_count, recorder.count("initialize")
        finally:
            await pool.close()

    session_count, inits = await _with_app(run)
    assert inits == 2, "空闲过期后应重新握手"
    assert session_count <= 1


@pytest.mark.asyncio
async def test_dead_session_is_replaced_on_next_call() -> None:
    """连接被动断开后，下一次调用应自动新建会话而不是一直失败。"""

    async def run(asgi: Any) -> tuple[str, int, int]:
        recorder = _Recorder(asgi)
        pool = McpConnectionPool(client_factory=recorder.factory)
        executor = McpToolExecutor(pool=pool)
        try:
            first = await _invoke(executor, "a")
            # 模拟会话被动断开：直接关闭池内全部会话 owner。
            for pooled in list(pool._sessions.values()):
                await pooled.close()
            second = await _invoke(executor, "b")
            assert second.output == "echo:b"
            return first.output, recorder.count("initialize"), pool.session_count
        finally:
            await pool.close()

    output, inits, session_count = await _with_app(run)
    assert output == "echo:a"
    assert inits == 2, "旧会话失效后应重新建连"
    assert session_count == 1


@pytest.mark.asyncio
async def test_closed_pool_rejects_new_calls() -> None:
    pool = McpConnectionPool()
    await pool.close()
    with pytest.raises(ToolExecutorError, match="已关闭"):
        async with pool.session(ENDPOINT):
            pass


@pytest.mark.asyncio
async def test_inprocess_tools_never_touch_the_pool() -> None:
    """内置工具必须绕开 MCP 通道。"""

    class _Recorder:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def execute(self, call: ToolCall, **kwargs: Any) -> Any:
            del kwargs
            from agentos.domain.loop import ToolResult

            self.calls.append(call.tool_name)
            return ToolResult(tool_call_id=call.id, output="local")

    recorder = _Recorder()
    pool = McpConnectionPool()
    executor = McpToolExecutor(inprocess_executor=recorder, pool=pool)  # type: ignore[arg-type]
    try:
        await executor.execute_endpoint(
            ToolCall(id="c1", tool_name="system.current_time", args={}),
            endpoint="inprocess://system",
            tenant_id="tenant-a",
            run_id="00000000-0000-0000-0000-000000000001",
            step_id="c1",
            timeout_seconds=5,
        )
    finally:
        await pool.close()

    assert recorder.calls == ["system.current_time"]
    assert pool.session_count == 0
