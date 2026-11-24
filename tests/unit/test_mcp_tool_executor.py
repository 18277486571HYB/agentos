"""McpToolExecutor / McpToolLister 的端到端测试。

用真实的 MCP 客户端（Streamable HTTP）连一个进程内 MCP 服务端，
ASGI 传输代替网络；验证的是「真的完成握手 + tools/list + tools/call」，
不是 mock 出来的返回值。
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from agentos.application.ports.tool_executor import ToolExecutorError
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall
from agentos.infrastructure.mcp.tool_executor import McpToolExecutor, McpToolLister

ENDPOINT = "https://plugin.example.com/mcp"


def _build_mcp_app() -> tuple[Any, Any]:
    """一个只暴露 demo.echo 的 MCP 服务端及其 ASGI 包装。"""
    from mcp.server.lowlevel import Server
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
    from mcp.types import TextContent, Tool

    server: Any = Server("test-plugin")

    @server.list_tools()
    async def list_tools() -> list[Tool]:
        return [
            Tool(
                name="demo.echo",
                description="回显文本",
                inputSchema={
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            )
        ]

    @server.call_tool(validate_input=False)
    async def call_tool(name: str, arguments: dict[str, Any]) -> list[Any]:
        if name != "demo.echo":
            raise ValueError(f"unknown tool {name}")
        return [TextContent(type="text", text=f"echo:{arguments.get('text')}")]

    manager = StreamableHTTPSessionManager(app=server, stateless=True, json_response=False)

    async def asgi(scope: Any, receive: Any, send: Any) -> None:
        await manager.handle_request(scope, receive, send)

    return manager, asgi


def _factory(asgi: Any) -> Any:
    """把 MCP SDK 的 HTTP 客户端工厂指向进程内 ASGI 应用。"""

    def build(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        del args, kwargs
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=asgi),
            base_url="http://test",
            timeout=httpx.Timeout(30.0, read=30.0),
        )

    return build


async def _with_server(fn: Any) -> Any:
    manager, asgi = _build_mcp_app()
    async with manager.run():
        return await fn(asgi)


@pytest.mark.asyncio
async def test_list_tools_reads_server_declaration() -> None:
    async def run(asgi: Any) -> list[dict[str, Any]]:
        return await McpToolLister(client_factory=_factory(asgi)).list_tools(ENDPOINT)

    tools = await _with_server(run)
    assert [tool["name"] for tool in tools] == ["demo.echo"]
    assert tools[0]["description"] == "回显文本"
    assert tools[0]["input_schema"]["required"] == ["text"]


@pytest.mark.asyncio
async def test_execute_endpoint_calls_real_mcp_tool() -> None:
    async def run(asgi: Any) -> Any:
        executor = McpToolExecutor(client_factory=_factory(asgi))
        return await executor.execute_endpoint(
            ToolCall(id="call-1", tool_name="demo.echo", args={"text": "hi"}),
            endpoint=ENDPOINT,
            tenant_id="tenant-a",
            run_id="run-1",
            step_id="call-1",
            timeout_seconds=30.0,
        )

    result = await _with_server(run)
    assert result.error is None
    assert result.output == "echo:hi"


@pytest.mark.asyncio
async def test_non_http_endpoint_is_rejected() -> None:
    executor = McpToolExecutor()
    with pytest.raises(ToolExecutorError, match="MCP Streamable HTTP"):
        await executor.execute_endpoint(
            ToolCall(id="call-1", tool_name="demo.echo", args={}),
            endpoint="ftp://example.com/tool",
            tenant_id="tenant-a",
            run_id="run-1",
            step_id="call-1",
            timeout_seconds=1.0,
        )


@pytest.mark.asyncio
async def test_inprocess_endpoint_delegates_without_network() -> None:
    """inprocess:// 必须走进程内执行器，不触发任何 MCP 连接。"""

    class _Recording:
        def __init__(self) -> None:
            self.seen: list[str] = []

        async def execute(self, call: ToolCall, **kwargs: Any) -> Any:
            del kwargs
            self.seen.append(call.tool_name)
            from agentos.domain.loop import ToolResult

            return ToolResult(tool_call_id=call.id, output="local")

    recorder = _Recording()
    executor = McpToolExecutor(inprocess_executor=recorder)  # type: ignore[arg-type]
    result = await executor.execute_endpoint(
        ToolCall(id="call-1", tool_name="system.current_time", args={}),
        endpoint="inprocess://system",
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="call-1",
        timeout_seconds=1.0,
        attachments=[InlineAttachment(
            attachment_id="a-1", display_name="x.txt", extension="txt", content=b"x"
        )],
    )
    assert recorder.seen == ["system.current_time"]
    assert result.output == "local"
