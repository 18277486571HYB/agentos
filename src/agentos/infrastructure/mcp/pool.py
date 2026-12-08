"""MCP 连接池：复用长期会话，避免每次工具调用重新握手。

为什么需要池：不复用时一次 ``tools/call`` 会产生 4 个 HTTP 请求
（``initialize`` / ``notifications/initialized`` / ``tools/call`` /
SDK 为校验 outputSchema 补发的 ``tools/list``）。握手开销与调用次数相乘后
会成为主要的额外延迟，因此按 Codex 的做法长期持有连接。

多租户服务端比本地 CLI 多出四条边界，这里逐条落实：

1. **按 (endpoint, headers) 隔离**：不同租户或不同凭据不共享连接；
2. **连接总数有上限**：超出直接拒绝，不无限建连；
3. **空闲回收**：超过 TTL 且无人使用的会话关闭，不长期占用服务端资源；
4. **故障隔离**：一条连接断开只影响自己的 key，其它租户的调用不受影响。

生命周期约束：``streamable_http_client`` 内部用 anyio 任务组，async context
必须在**进入它的同一个任务**里退出。因此每条会话的握手、SSE 后台流和关闭
都放在专属 owner 协程里完成；调用方只拿 ``ClientSession`` 发 JSON-RPC 请求
（SDK 按 request id 复用，支持并发调用）。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx

from agentos.application.ports.tool_executor import ToolExecutorError
from agentos.domain.trace_context import TRACE_ID_HEADER, current_trace_id

LOGGER = logging.getLogger(__name__)

_DEFAULT_MAX_SESSIONS = 64
_DEFAULT_IDLE_SECONDS = 120.0
_DEFAULT_STARTUP_TIMEOUT = 30.0
_DEFAULT_HTTP_TIMEOUT = 30.0
_DEFAULT_READ_TIMEOUT = 300.0
_CLOSE_TIMEOUT = 5.0


def endpoint_url(endpoint: str) -> str:
    """把插件端点规范成 MCP 客户端可用的 URL。"""
    value = (endpoint or "").strip()
    if not value.startswith(("http://", "https://")):
        raise ToolExecutorError(
            f"不支持的插件端点 {value!r}：外部插件必须是 MCP Streamable HTTP 地址"
        )
    return value


async def _attach_trace_id_hook(request: httpx.Request) -> None:
    """按次动态附加当前协程的 X-Trace-Id，不污染连接池复用键。"""
    trace_id = current_trace_id()
    if trace_id and TRACE_ID_HEADER not in request.headers:
        request.headers[TRACE_ID_HEADER] = trace_id


@asynccontextmanager
async def open_http_client(
    headers: dict[str, str] | None,
    factory: Any = None,
) -> AsyncIterator[httpx.AsyncClient | None]:
    """提供一次 MCP 会话使用的 HTTP 客户端。

    没有自定义头也没有注入工厂时返回 None，让 MCP SDK 用它自带的默认客户端
    （含推荐超时与重定向策略）；否则创建客户端并在退出时关闭。
    ``factory`` 是测试替换传输层的扩展点（例如指向进程内 ASGI 服务端），
    注入的工厂同样要带上调用方请求头，否则鉴权头会被静默丢弃。
    """
    if factory is not None:
        client = factory()
        if headers:
            client.headers.update(headers)
        existing_hooks = list(client.event_hooks.get("request", []))
        if _attach_trace_id_hook not in existing_hooks:
            client.event_hooks["request"] = [*existing_hooks, _attach_trace_id_hook]
    elif headers:
        client = httpx.AsyncClient(
            headers=headers,
            timeout=httpx.Timeout(_DEFAULT_HTTP_TIMEOUT, read=_DEFAULT_READ_TIMEOUT),
            follow_redirects=False,
            event_hooks={"request": [_attach_trace_id_hook]},
        )
    else:
        yield None
        return
    try:
        yield client
    finally:
        await client.aclose()


class _PooledSession:
    """一条长期持有的 MCP 会话；生命周期由专属 owner 协程持有。"""

    def __init__(
        self,
        url: str,
        headers: dict[str, str] | None,
        client_factory: Any,
        *,
        startup_timeout: float = _DEFAULT_STARTUP_TIMEOUT,
    ) -> None:
        self._url = url
        self._headers = headers
        self._client_factory = client_factory
        self._startup_timeout = startup_timeout
        self._session: Any = None
        self._error: BaseException | None = None
        self._ready = asyncio.Event()
        self._stop = asyncio.Event()
        self._owner: asyncio.Task[None] | None = None
        self._dead = False
        self.users = 0
        self.last_used = time.monotonic()

    @property
    def url(self) -> str:
        return self._url

    @property
    def alive(self) -> bool:
        return not self._dead and self._session is not None

    def start(self) -> None:
        self._owner = asyncio.create_task(self._serve(), name=f"mcp-session:{self._url}")

    @asynccontextmanager
    async def _open_session(self) -> AsyncIterator[Any]:
        try:
            from mcp import ClientSession
            from mcp.client.streamable_http import streamable_http_client
        except ImportError as exc:
            raise ToolExecutorError(
                "mcp 客户端未安装，无法调用外部工具插件（pip install -e .[mcp]）"
            ) from exc

        async with open_http_client(self._headers, self._client_factory) as client:
            async with streamable_http_client(self._url, http_client=client) as (
                read_stream,
                write_stream,
                _,
            ):
                async with ClientSession(read_stream, write_stream) as session:
                    await asyncio.wait_for(session.initialize(), timeout=self._startup_timeout)
                    yield session

    async def _serve(self) -> None:
        """持有会话直到收到停止信号，或连接自身中断。"""
        try:
            async with self._open_session() as session:
                self._session = session
                self._ready.set()
                await self._stop.wait()
        except asyncio.CancelledError:
            self._dead = True
            raise
        except BaseException as exc:
            self._error = exc
            self._dead = True
            LOGGER.warning("MCP 会话中断，将从连接池移除", extra={"endpoint": self._url})
        finally:
            self._session = None
            self._dead = True
            self._ready.set()

    async def ready_session(self) -> Any:
        """等待握手完成并返回可用的 ClientSession。"""
        try:
            await asyncio.wait_for(self._ready.wait(), timeout=self._startup_timeout + 5)
        except TimeoutError as exc:
            raise ToolExecutorError(
                f"MCP 服务端 {self._url} 握手超时（{self._startup_timeout}s）"
            ) from exc
        if self._session is None:
            detail = self._error or "会话未建立"
            raise ToolExecutorError(f"MCP 服务端 {self._url} 连接失败：{detail}")
        return self._session

    def begin_use(self) -> None:
        self.users += 1
        self.last_used = time.monotonic()

    def end_use(self) -> None:
        self.users = max(0, self.users - 1)
        self.last_used = time.monotonic()

    async def close(self) -> None:
        """请求 owner 优雅退出；超时则取消。"""
        self._dead = True
        self._stop.set()
        owner = self._owner
        if owner is None or owner.done():
            return
        try:
            await asyncio.wait_for(asyncio.shield(owner), timeout=_CLOSE_TIMEOUT)
        except TimeoutError:
            owner.cancel()
            try:
                await owner
            except (asyncio.CancelledError, Exception):
                pass
        except (asyncio.CancelledError, Exception):
            pass


class McpConnectionPool:
    """按 ``(endpoint, headers)`` 复用 MCP 会话的连接池。"""

    def __init__(
        self,
        *,
        max_sessions: int = _DEFAULT_MAX_SESSIONS,
        idle_seconds: float = _DEFAULT_IDLE_SECONDS,
        startup_timeout: float = _DEFAULT_STARTUP_TIMEOUT,
        client_factory: Any = None,
    ) -> None:
        if max_sessions <= 0:
            raise ValueError("max_sessions 必须为正整数")
        if idle_seconds <= 0:
            raise ValueError("idle_seconds 必须为正数")
        self._max_sessions = max_sessions
        self._idle_seconds = idle_seconds
        self._startup_timeout = startup_timeout
        self._client_factory = client_factory
        self._sessions: dict[tuple[Any, ...], _PooledSession] = {}
        self._lock = asyncio.Lock()
        self._closed = False

    @property
    def session_count(self) -> int:
        """当前池内会话数（含正在回收的）。"""
        return len(self._sessions)

    @asynccontextmanager
    async def session(
        self,
        endpoint: str,
        headers: dict[str, str] | None = None,
    ) -> AsyncIterator[Any]:
        """借出一条已握手的 ClientSession，退出时归还。"""
        url = endpoint_url(endpoint)
        pooled = await self._get_or_create(url, headers)
        pooled.begin_use()
        try:
            yield await pooled.ready_session()
        finally:
            pooled.end_use()

    async def _get_or_create(self, url: str, headers: dict[str, str] | None) -> _PooledSession:
        if self._closed:
            raise ToolExecutorError("MCP 连接池已关闭")
        await self._evict_idle()
        key = (url, tuple(sorted((headers or {}).items())))
        async with self._lock:
            pooled = self._sessions.get(key)
            if pooled is not None and pooled.alive:
                return pooled
            if pooled is not None:
                # 连接已中断：就地替换，避免后续调用反复命中死会话。
                self._sessions.pop(key, None)
                await pooled.close()
            if len(self._sessions) >= self._max_sessions:
                raise ToolExecutorError(
                    f"MCP 连接池已达上限（{self._max_sessions} 条）；"
                    "请检查接入的插件端点是否过多，或调大池容量"
                )
            pooled = _PooledSession(
                url,
                headers,
                self._client_factory,
                startup_timeout=self._startup_timeout,
            )
            self._sessions[key] = pooled
            pooled.start()
            return pooled

    async def _evict_idle(self) -> None:
        now = time.monotonic()
        async with self._lock:
            expired = [
                (key, pooled)
                for key, pooled in self._sessions.items()
                if pooled.users == 0 and now - pooled.last_used > self._idle_seconds
            ]
            for key, _ in expired:
                self._sessions.pop(key, None)
        for _, pooled in expired:
            await pooled.close()

    async def close(self) -> None:
        """关闭全部会话；停止后不再接受新的调用。"""
        self._closed = True
        async with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        if sessions:
            await asyncio.gather(*(session.close() for session in sessions), return_exceptions=True)
