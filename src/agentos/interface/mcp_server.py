"""MCP 服务端（Streamable HTTP）：把基座可观测性数据暴露给外部 Agent 调试。

传输与协议：
- 挂载在 ``/v1/mcp``，实现 MCP Streamable HTTP（JSON-RPC over POST，SSE 响应）。
  采用无状态模式：每个请求独立握手，服务端不保存会话，进程重启或水平扩容后
  客户端不会因 session 失效而中断。
- 工具清单与内置插件共用 ``ops_tools.OPS_TOOLS``，查询实现共用
  ``application.observability_service.ObservabilityQueries``，两条入口口径一致。

认证与租户（两种模式）：
- 平台管理模式：平台管理员（``agentos.platform.manage`` 或 ``__platform__`` 租户）
  必须携带 ``X-AgentOS-Tenant`` 指定目标租户；缺失返回 400。
- 租户自助模式：租户自己的机器令牌持有 ``agentos.observability.read`` 时，
  租户固定为该令牌的 ``principal.tenant_id``，只能读自己的数据；
  此时携带 ``X-AgentOS-Tenant`` 一律 403（防止借头改租户）。
- 其余情况一律 403。
- 认证在 ASGI 层完成后再把请求交给 MCP 传输层；MCP 处理器从 Starlette Request
  的 state 读取已校验租户，工具参数无法指定租户。

依赖：``mcp`` 为可选依赖（``pip install -e .[mcp]``）。未安装时组装层跳过注册，
其余 API 行为不变。
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, MutableMapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork
    from agentos.security.ports import Principal

LOGGER = logging.getLogger(__name__)

MCP_PATH = "/v1/mcp"
MCP_SERVER_NAME = "agentos-observability"
MCP_SERVER_VERSION = "1.0.0"

UowFactory = Callable[[], "UnitOfWork"]
TokenVerifier = Callable[[str], Awaitable["Principal"]]

AsgiScope = MutableMapping[str, Any]
AsgiMessage = MutableMapping[str, Any]
AsgiReceive = Callable[[], Awaitable[AsgiMessage]]
AsgiSend = Callable[[AsgiMessage], Awaitable[None]]


def tool_definitions() -> list[dict[str, Any]]:
    """MCP tools/list 返回的工具定义（与内置插件同源）。"""
    from agentos.infrastructure.tools.ops_tools import OPS_TOOLS

    return [
        {
            "name": tool["name"],
            "description": tool["description"],
            "inputSchema": tool["input_schema"],
        }
        for tool in OPS_TOOLS
    ]


class MCPAsgiApp:
    """MCP 传输层 + 认证包装的 ASGI 应用。

    做成类而非闭包：Starlette 的 ``Route`` 只对「类实例」按 ASGI 处理，
    对函数会当成 ``endpoint(request) -> response``；用实例才能把
    ``/v1/mcp`` 注册为精确路径，避免 ``Mount`` 对无尾斜杠请求返回 307
    重定向（多数 MCP 客户端不会跟随）。
    """

    def __init__(self, *, uow_factory: UowFactory, token_verifier: TokenVerifier) -> None:
        from mcp.server.lowlevel import Server
        from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
        from mcp.types import CallToolResult, TextContent, Tool

        self._uow_factory = uow_factory
        self._token_verifier = token_verifier

        server: Server[Any, Any] = Server(MCP_SERVER_NAME, version=MCP_SERVER_VERSION)

        # MCP Python SDK 的装饰器工厂缺少返回类型注解，strict mypy 会判为
        # untyped-decorator / no-untyped-call；运行时行为不受影响。
        @server.list_tools()  # type: ignore[untyped-decorator,no-untyped-call]
        async def _list_tools() -> list[Tool]:
            return [Tool.model_validate(item) for item in tool_definitions()]

        @server.call_tool(validate_input=True)  # type: ignore[untyped-decorator]
        async def _call_tool(name: str, arguments: dict[str, Any]) -> CallToolResult:
            tenant_id = _request_tenant()
            from agentos.application.observability_service import (
                ObservabilityQueries,
                dispatch,
            )
            from agentos.infrastructure.postgres.tenant_context import tenant_scope

            queries = ObservabilityQueries(
                uow_factory=self._uow_factory, scope_factory=tenant_scope
            )
            try:
                text = await dispatch(queries, name, arguments, tenant_id=tenant_id)
            except Exception:
                # MCP 约定工具错误放进 isError 结果，而不是让 JSON-RPC 层报错，
                # 否则客户端拿不到可读的失败原因。
                LOGGER.exception("MCP 工具执行失败", extra={"tool": name})
                return CallToolResult(
                    content=[TextContent(type="text", text=f"工具执行失败：{name}")],
                    isError=True,
                )
            return CallToolResult(content=[TextContent(type="text", text=text)], isError=False)

        self.session_manager = StreamableHTTPSessionManager(
            app=server,
            stateless=True,
            json_response=False,
            # FastAPI 前置层已做请求大小/超时约束；MCP 自身的 DNS rebinding 防护
            # 默认只允许空 Host 列表，会把所有真实客户端挡在 421，故关闭并由
            # 部署层（反向代理/网关）负责 Host 校验。
            security_settings=_permissive_security(),
        )

    async def __call__(self, scope: AsgiScope, receive: AsgiReceive, send: AsgiSend) -> None:
        if scope.get("type") != "http":
            await _send_error(scope, "", send, 400, "VALIDATION_ERROR", "仅支持 HTTP 请求")
            return
        if not await _authenticate(scope, send, token_verifier=self._token_verifier):
            return
        await self.session_manager.handle_request(scope, receive, send)


def build_asgi_app(*, uow_factory: UowFactory, token_verifier: TokenVerifier) -> MCPAsgiApp:
    """构造 MCP ASGI 应用实例；``session_manager`` 供组装层管理生命周期。"""
    return MCPAsgiApp(uow_factory=uow_factory, token_verifier=token_verifier)


async def _authenticate(scope: AsgiScope, send: AsgiSend, *, token_verifier: TokenVerifier) -> bool:
    """ASGI 层认证：Bearer + 平台管理员或租户自助 scope，并确定数据租户。

    通过后把租户写进 ``scope["state"]``，MCP 处理器据此确定数据作用域；
    未通过时直接返回统一错误响应（JSON-RPC 层不会看到该请求）。

    租户确定规则：
    - 平台管理员：取 ``X-AgentOS-Tenant``（必填，缺失 400）。
    - 租户自助（``agentos.observability.read``）：固定为 principal.tenant_id，
      请求携带租户头时直接 403，避免「头覆盖」绕过租户隔离。
    """
    from starlette.requests import Request

    from agentos.interface.platform_auth import (
        OBSERVABILITY_READ_SCOPE,
        TENANT_HEADER,
        is_platform_admin,
    )
    from agentos.security.ports import AuthenticationError

    request = Request(scope)
    request_id = _header(request, "X-Request-Id")

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        await _send_error(scope, request_id, send, 401, "UNAUTHENTICATED", "缺少 Bearer Token")
        return False
    try:
        principal = await token_verifier(auth_header[len("Bearer ") :])
    except AuthenticationError:
        await _send_error(
            scope, request_id, send, 401, "UNAUTHENTICATED", "认证失败，请提供有效的 Bearer Token"
        )
        return False
    except Exception:
        LOGGER.exception("MCP 认证异常")
        await _send_error(scope, request_id, send, 401, "UNAUTHENTICATED", "认证失败")
        return False

    header_tenant = (request.headers.get(TENANT_HEADER) or "").strip()

    if is_platform_admin(principal):
        if not header_tenant:
            await _send_error(
                scope, request_id, send, 400, "VALIDATION_ERROR", "缺少 X-AgentOS-Tenant 请求头"
            )
            return False
        tenant = header_tenant
    elif OBSERVABILITY_READ_SCOPE in principal.scopes:
        if header_tenant:
            await _send_error(
                scope,
                request_id,
                send,
                403,
                "FORBIDDEN",
                "租户自助模式不接受 X-AgentOS-Tenant 请求头：数据范围固定为本令牌所属租户",
            )
            return False
        tenant = principal.tenant_id
    else:
        await _send_error(
            scope,
            request_id,
            send,
            403,
            "FORBIDDEN",
            f"需要平台管理员或 {OBSERVABILITY_READ_SCOPE} 权限",
        )
        return False

    state = scope.setdefault("state", {})
    state["agentos_tenant"] = tenant
    return True


def _header(request: Any, name: str) -> str:
    return str(request.headers.get(name, ""))


async def _send_error(
    scope: AsgiScope,
    request_id: str,
    send: AsgiSend,
    status: int,
    code: str,
    message: str,
) -> None:
    from starlette.responses import JSONResponse

    from agentos.interface.dto import ErrorResponse

    body = ErrorResponse(code=code, message=message, request_id=request_id or "mcp").model_dump()
    response = JSONResponse(body, status_code=status)
    await response(scope, _empty_receive, send)


async def _empty_receive() -> AsgiMessage:
    """拒绝分支不读取请求体：给 ASGI 响应一个立即返回空消息的 receive。"""
    return {"type": "http.request", "body": b"", "more_body": False}


def _permissive_security() -> Any:
    from mcp.server.transport_security import TransportSecuritySettings

    return TransportSecuritySettings(enable_dns_rebinding_protection=False)


def _request_tenant() -> str:
    """从当前 MCP 请求的 Starlette Request 上取已校验租户。"""
    from mcp.server.lowlevel.server import request_ctx

    ctx = request_ctx.get()
    request = getattr(ctx, "request", None)
    tenant = getattr(getattr(request, "state", None), "agentos_tenant", None)
    if not tenant:
        raise RuntimeError("MCP 请求缺少已认证租户上下文：请确认请求经过 /v1/mcp 的认证环节")
    return str(tenant)
