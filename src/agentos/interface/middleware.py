"""HTTP 接口层中间件：RequestIdMiddleware 和 AuthMiddleware。

规则：
- 中间件只负责协议映射，不执行业务逻辑。
- AuthMiddleware 从 Authorization 头提取 Bearer Token，调用 TokenVerifier 验证，
  将 AuthContext 写入 request.state.auth；失败时立即返回 401/403，不继续调用链。
- 公开路径（如 /healthz）通过 skip_paths 配置绕过认证检查。
- 禁止将 token、Principal 或 JWT payload 写入日志。
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from agentos.domain.trace_context import (
    TRACE_ID_HEADER,
    extract_trace_id,
    trace_scope,
)
from agentos.security.auth_context import AuthContext, build_auth_context, extract_bearer_token
from agentos.security.ports import AuthenticationError, AuthorizationError, TokenVerifier

LOGGER = logging.getLogger(__name__)


class RequestIdMiddleware(BaseHTTPMiddleware):
    """为每个请求注入唯一 request_id 与 trace_id，并将其写入响应头。

    request_id / trace_id 写入 request.state，同时把 trace_id 绑定到当前协程的
    contextvars 作用域，供日志、Outbox 消息和下游请求自动透传。
    """

    async def dispatch(self, request: Request, call_next: object) -> Response:
        # 优先使用调用方传入的 X-Request-Id，不存在时自动生成
        request_id = request.headers.get("X-Request-Id") or str(uuid.uuid4())
        trace_id = extract_trace_id(request.headers) or request_id
        request.state.request_id = request_id
        request.state.trace_id = trace_id
        with trace_scope(trace_id):
            response: Response = await call_next(request)  # type: ignore[operator]
        response.headers["X-Request-Id"] = request_id
        response.headers[TRACE_ID_HEADER] = trace_id
        return response


class AuthMiddleware(BaseHTTPMiddleware):
    """Bearer Token 认证中间件。

    验证通过后将 AuthContext 写入 request.state.auth，
    路由层通过 AuthContextDep.require(request.state.auth) 取出，不再重复验证。

    skip_paths：前缀匹配，命中则跳过认证（适用于健康检查、metrics 等公开端点）。
    默认跳过 /healthz、/metrics 和 /docs、/openapi.json。
    """

    _DEFAULT_SKIP_PREFIXES: tuple[str, ...] = (
        "/healthz",
        "/metrics",
        "/docs",
        "/openapi.json",
        "/redoc",
    )

    def __init__(
        self,
        app: Any,
        *,
        verifier: TokenVerifier,
        skip_paths: tuple[str, ...] | None = None,
    ) -> None:
        super().__init__(app)
        self._verifier = verifier
        self._skip_prefixes: tuple[str, ...] = (
            skip_paths if skip_paths is not None else self._DEFAULT_SKIP_PREFIXES
        )

    async def dispatch(self, request: Request, call_next: object) -> Response:
        # 公开路径直接放行，不写入 auth 上下文
        path = request.url.path
        if any(path.startswith(prefix) for prefix in self._skip_prefixes):
            return await call_next(request)  # type: ignore[operator,no-any-return]

        # 提取并验证 Bearer Token
        try:
            token = extract_bearer_token(request.headers.get("Authorization"))
            auth_ctx: AuthContext = await build_auth_context(token, verifier=self._verifier)
        except AuthenticationError as exc:
            LOGGER.info(
                "认证失败",
                extra={
                    "path": path,
                    "method": request.method,
                    "request_id": getattr(request.state, "request_id", None),
                },
            )
            return JSONResponse(
                status_code=401,
                content={"code": "unauthenticated", "message": str(exc)},
            )
        except AuthorizationError as exc:
            return JSONResponse(
                status_code=403,
                content={"code": "forbidden", "message": str(exc)},
            )

        request.state.auth = auth_ctx
        return await call_next(request)  # type: ignore[operator,no-any-return]
