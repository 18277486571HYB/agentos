"""McpToolExecutor：通过 MCP Streamable HTTP 调用外部插件工具。

端点约定（见 ``plugin_governance.validate_entry_endpoint``）：

- ``inprocess://xxx`` → 进程内内置工具，委托 ``InProcessToolExecutor``；
- ``http://`` / ``https://`` → 第三方 MCP 服务端，按 MCP Streamable HTTP 协议调用。

外部调用优先走 ``McpConnectionPool``：会话按 ``(endpoint, headers)`` 复用，
稳态下每次 ``tools/call`` 只产生一个 HTTP 请求。未注入连接池时退化为
“一次调用一个会话”，供单测和一次性脚本使用。

``McpToolLister`` 用于插件安装时拉取服务端的 ``tools/list``，把它写入
``tool_registry``，避免 manifest 手写工具定义与真实服务漂移。
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from agentos.application.ports.tool_executor import (
    ToolExecutorError,
    ToolTimeoutError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.infrastructure.mcp.pool import (
    McpConnectionPool,
    endpoint_url,
    open_http_client,
)
from agentos.infrastructure.tools.inprocess_executor import (
    InProcessToolExecutor,
    is_inprocess,
)

LOGGER = logging.getLogger(__name__)

# 工具元数据里可选的 MCP 请求头，用于传给需要鉴权的第三方 MCP 服务端。
# 建议只放低权限令牌；该值随工具定义进入 tool_registry，不做加密存储。
_HEADERS_METADATA_KEY = "mcp_headers"


def headers_from_metadata(metadata: dict[str, Any] | None) -> dict[str, str] | None:
    """从工具元数据取出静态请求头；结构非法时忽略，不让调用因此失败。"""
    if not metadata:
        return None
    raw = metadata.get(_HEADERS_METADATA_KEY)
    if not isinstance(raw, dict) or not raw:
        return None
    return {str(key): str(value) for key, value in raw.items()}


def _result_text(result: Any) -> str:
    """把 MCP CallToolResult 的内容块拼成纯文本输出。"""
    parts: list[str] = []
    for block in getattr(result, "content", None) or []:
        text = getattr(block, "text", None)
        if text is not None:
            parts.append(str(text))
            continue
        # 非文本块（图片、资源引用）：保留结构化描述，避免静默丢弃。
        dumped = getattr(block, "model_dump", None)
        if callable(dumped):
            parts.append(json.dumps(dumped(), ensure_ascii=False))
    return "\n".join(parts)


class McpToolExecutor:
    """按端点分派：内置工具走进程内，外部插件走 MCP Streamable HTTP。

    ``pool`` 提供会话复用（生产环境由 Worker 装配并在退出时关闭）；
    为 None 时每次调用建立独立会话，用于单测与一次性脚本。
    ``client_factory`` 是 MCP SDK 暴露的 HTTP 客户端扩展点，仅用于测试替换
    传输层（例如把请求路由到进程内的 ASGI MCP 服务端）。
    """

    def __init__(
        self,
        inprocess_executor: InProcessToolExecutor | None = None,
        *,
        pool: McpConnectionPool | None = None,
        client_factory: Any = None,
    ) -> None:
        self._inprocess_executor = inprocess_executor
        self._pool = pool
        self._client_factory = client_factory

    def _default_inprocess_executor(self) -> InProcessToolExecutor:
        from agentos.infrastructure.tools.inline_attachment_resolver import (
            InlineAttachmentResolverFactory,
        )

        return InProcessToolExecutor(InlineAttachmentResolverFactory())

    async def execute_endpoint(
        self,
        call: ToolCall,
        *,
        endpoint: str,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
        session_id: str | None = None,
        task_id: str | None = None,
        user_id: str | None = None,
        attachments: list[InlineAttachment] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> ToolResult:
        """执行一次工具调用；内置工具不经过网络。"""
        if is_inprocess(endpoint):
            executor = self._inprocess_executor or self._default_inprocess_executor()
            return await executor.execute(
                call,
                tenant_id=tenant_id,
                run_id=run_id,
                step_id=step_id,
                timeout_seconds=timeout_seconds,
                session_id=session_id,
                task_id=task_id,
                user_id=user_id,
                attachments=attachments,
            )

        result = await self._call_mcp(
            tool_name=call.tool_name,
            arguments=dict(call.args or {}),
            endpoint=endpoint,
            timeout_seconds=timeout_seconds,
            headers=headers_from_metadata(metadata),
        )
        text = _result_text(result)
        if getattr(result, "isError", False):
            return ToolResult(
                tool_call_id=call.id,
                output=text,
                error=text or "MCP 工具返回错误",
            )
        return ToolResult(tool_call_id=call.id, output=text, error=None)

    async def _call_mcp(
        self,
        *,
        tool_name: str,
        arguments: dict[str, Any],
        endpoint: str,
        timeout_seconds: float,
        headers: dict[str, str] | None,
    ) -> Any:
        """调用 tools/call；优先复用连接池里的会话。"""
        url = endpoint_url(endpoint)
        try:
            return await asyncio.wait_for(
                self._invoke(url, tool_name, arguments, headers),
                timeout=timeout_seconds,
            )
        except TimeoutError as exc:
            raise ToolTimeoutError(
                f"MCP 工具 {tool_name!r} 调用超时（{timeout_seconds}s）"
            ) from exc
        except (ToolExecutorError, ToolTimeoutError):
            raise
        except Exception as exc:
            LOGGER.warning(
                "MCP 工具调用失败",
                extra={"tool_name": tool_name, "endpoint": url},
                exc_info=True,
            )
            raise ToolExecutorError(f"MCP 工具 {tool_name!r} 执行失败：{exc}") from exc

    async def _invoke(
        self,
        url: str,
        tool_name: str,
        arguments: dict[str, Any],
        headers: dict[str, str] | None,
    ) -> Any:
        if self._pool is not None:
            async with self._pool.session(url, headers) as session:
                return await session.call_tool(tool_name, arguments)
        async with self._ephemeral_session(url, headers) as session:
            return await session.call_tool(tool_name, arguments)

    @asynccontextmanager
    async def _ephemeral_session(
        self, url: str, headers: dict[str, str] | None
    ) -> AsyncIterator[Any]:
        """没有连接池时的降级路径：一次调用一个会话。"""
        try:
            from mcp import ClientSession
            from mcp.client.streamable_http import streamable_http_client
        except ImportError as exc:
            raise ToolExecutorError(
                "mcp 客户端未安装，无法调用外部工具插件（pip install -e .[mcp]）"
            ) from exc

        async with open_http_client(headers, self._client_factory) as client:
            async with streamable_http_client(url, http_client=client) as (
                read_stream,
                write_stream,
                _,
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    yield session


class McpToolLister:
    """插件安装时拉取 MCP 服务端的工具清单。

    ``pool`` 非空时复用池内会话；否则建立一次性会话（安装是低频操作）。
    """

    def __init__(
        self,
        *,
        timeout_seconds: float = 30.0,
        client_factory: Any = None,
        pool: McpConnectionPool | None = None,
    ) -> None:
        self._timeout_seconds = timeout_seconds
        self._client_factory = client_factory
        self._pool = pool

    async def list_tools(
        self,
        endpoint: str,
        *,
        headers: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        """返回 ``tools/list`` 声明的工具定义（name / description / input_schema）。"""
        url = endpoint_url(endpoint)
        try:
            listed = await asyncio.wait_for(
                self._fetch(url, headers), timeout=self._timeout_seconds
            )
        except TimeoutError as exc:
            raise ToolExecutorError(f"MCP 服务端 {url} 的 tools/list 超时") from exc
        except ToolExecutorError:
            raise
        except Exception as exc:
            raise ToolExecutorError(f"MCP 服务端 {url} 的 tools/list 失败：{exc}") from exc

        definitions: list[dict[str, Any]] = []
        for tool in getattr(listed, "tools", None) or []:
            schema = getattr(tool, "inputSchema", None)
            definitions.append(
                {
                    "name": str(getattr(tool, "name", "")),
                    "description": str(getattr(tool, "description", "") or ""),
                    "input_schema": schema if isinstance(schema, dict) else {},
                }
            )
        return definitions

    async def _fetch(self, url: str, headers: dict[str, str] | None) -> Any:
        if self._pool is not None:
            async with self._pool.session(url, headers) as session:
                return await session.list_tools()

        async with self._ephemeral_listing(url, headers) as session:
            return await session.list_tools()

    @asynccontextmanager
    async def _ephemeral_listing(
        self, url: str, headers: dict[str, str] | None
    ) -> AsyncIterator[Any]:
        try:
            from mcp import ClientSession
            from mcp.client.streamable_http import streamable_http_client
        except ImportError as exc:
            raise ToolExecutorError(
                "mcp 客户端未安装，无法拉取插件工具清单（pip install -e .[mcp]）"
            ) from exc

        async with open_http_client(headers, self._client_factory) as client:
            async with streamable_http_client(url, http_client=client) as (
                read_stream,
                write_stream,
                _,
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await session.initialize()
                    yield session
