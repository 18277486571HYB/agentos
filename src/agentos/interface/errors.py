"""HTTP 接口层统一错误映射。

规则：此模块只依赖 FastAPI、Pydantic 和 domain/application 层的异常类型。
所有面向客户端的错误必须经过此模块映射，禁止在路由层直接构造 JSONResponse。
"""

from __future__ import annotations

import logging
import uuid

from fastapi import Request
from fastapi.responses import JSONResponse

from agentos.application.run_repository import RunNotFoundError
from agentos.application.use_cases.create_step import RunNotActiveError
from agentos.application.use_cases.update_run_status import RunAlreadyTerminalError
from agentos.interface.dto import ErrorResponse
from agentos.security.ports import AuthenticationError, AuthorizationError

LOGGER = logging.getLogger(__name__)


def _make_error(code: str, message: str, request_id: str | None = None) -> dict[str, object]:
    """构造统一错误响应体字典。"""
    return ErrorResponse(code=code, message=message, request_id=request_id).model_dump()


def _request_id(request: Request) -> str:
    """从请求状态中取出中间件注入的 request_id；如果中间件未运行则生成新 ID。"""
    return getattr(request.state, "request_id", None) or str(uuid.uuid4())


async def handle_authentication_error(request: Request, exc: AuthenticationError) -> JSONResponse:
    """Token 无效或过期，返回 401。严禁将异常消息原样暴露给客户端。"""
    rid = _request_id(request)
    LOGGER.warning("认证失败", extra={"request_id": rid, "path": request.url.path})
    return JSONResponse(
        status_code=401,
        content=_make_error("UNAUTHENTICATED", "认证失败，请提供有效的 Bearer Token", rid),
    )


async def handle_authorization_error(request: Request, exc: AuthorizationError) -> JSONResponse:
    """权限不足，返回 403。"""
    rid = _request_id(request)
    LOGGER.warning("权限不足", extra={"request_id": rid, "path": request.url.path})
    return JSONResponse(
        status_code=403,
        content=_make_error("FORBIDDEN", "权限不足，无法执行此操作", rid),
    )


async def handle_run_not_found(request: Request, exc: RunNotFoundError) -> JSONResponse:
    """Run 不存在或不属于当前租户，返回 404。不暴露跨租户信息。"""
    rid = _request_id(request)
    LOGGER.info(
        "运行记录未找到",
        extra={"request_id": rid, "run_id": str(exc.run_id)},
    )
    return JSONResponse(
        status_code=404,
        content=_make_error("NOT_FOUND", f"运行记录 {exc.run_id} 不存在", rid),
    )


async def handle_run_already_terminal(
    request: Request, exc: RunAlreadyTerminalError
) -> JSONResponse:
    """尝试迁移已处于终态的 Run，返回 409。"""
    rid = _request_id(request)
    LOGGER.info(
        "尝试迁移终态运行",
        extra={"request_id": rid, "run_id": str(exc.run_id), "status": str(exc.current_status)},
    )
    return JSONResponse(
        status_code=409,
        content=_make_error(
            "RUN_ALREADY_TERMINAL",
            f"运行记录 {exc.run_id} 已处于终态 {exc.current_status}，不允许再次迁移状态",
            rid,
        ),
    )


async def handle_run_not_active(request: Request, exc: RunNotActiveError) -> JSONResponse:
    """向已处于终态的 Run 追加步骤，返回 409。"""
    rid = _request_id(request)
    LOGGER.info(
        "尝试向终态运行追加步骤",
        extra={"request_id": rid, "run_id": str(exc.run_id)},
    )
    return JSONResponse(
        status_code=409,
        content=_make_error(
            "RUN_NOT_ACTIVE",
            f"运行记录 {exc.run_id} 已处于终态，无法继续追加步骤",
            rid,
        ),
    )


async def handle_unhandled_exception(request: Request, exc: Exception) -> JSONResponse:
    """兜底处理所有未捕获异常，返回 500。严禁将异常详情暴露给客户端。"""
    rid = _request_id(request)
    LOGGER.exception(
        "未处理的服务器异常",
        extra={"request_id": rid, "path": request.url.path},
    )
    return JSONResponse(
        status_code=500,
        content=_make_error("INTERNAL_ERROR", "服务器内部错误，请稍后重试", rid),
    )
