"""HTTP 接口层统一错误映射。

规则：此模块只依赖 FastAPI、Pydantic 和 domain/application 层的异常类型。
所有面向客户端的错误必须经过此模块映射，禁止在路由层直接构造 JSONResponse。
"""

from __future__ import annotations

import logging
import uuid

from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from agentos.application.run_repository import RunNotFoundError
from agentos.application.use_cases.create_step import RunNotActiveError
from agentos.application.use_cases.update_run_status import RunAlreadyTerminalError
from agentos.domain.errors import AgentOSError, ErrorCode
from agentos.interface.dto import ErrorResponse
from agentos.security.ports import AuthenticationError, AuthorizationError

LOGGER = logging.getLogger(__name__)


def _make_error(code: str, message: str, request_id: str | None = None) -> dict[str, object]:
    """构造统一错误响应体字典。"""
    return ErrorResponse(code=code, message=message, request_id=request_id).model_dump()


def _request_id(request: Request) -> str:
    """从请求状态中取出中间件注入的 request_id；如果中间件未运行则生成新 ID。"""
    return getattr(request.state, "request_id", None) or str(uuid.uuid4())


async def handle_agent_os_error(request: Request, exc: AgentOSError) -> JSONResponse:
    """领域错误统一映射：AgentOSError 子类按 error_code 归位 HTTP 状态码。

    覆盖平台管理域新增路由（tenants/admin）抛出的领域错误，使其与既有
    端点一样返回统一 ErrorResponse；各路由内已就地映射的仍以路由为准。
    """
    rid = _request_id(request)
    status_code = _HTTP_STATUS_BY_CODE.get(exc.code, 500)
    if status_code >= 500:
        LOGGER.exception("领域错误按内部错误处理", extra={"request_id": rid})
    else:
        LOGGER.info(
            "请求被领域规则拒绝",
            extra={"request_id": rid, "path": request.url.path, "error_code": str(exc.code)},
        )
    return JSONResponse(
        status_code=status_code,
        content=_make_error(str(exc.code).upper(), str(exc), rid),
    )


# ErrorCode → HTTP 状态码；未列出的按 500 兜底（handle_unhandled_exception 语义）。
_HTTP_STATUS_BY_CODE: dict[ErrorCode, int] = {
    ErrorCode.INVALID_ARGUMENT: 422,
    ErrorCode.MISSING_REQUIRED_FIELD: 422,
    ErrorCode.VALUE_OUT_OF_RANGE: 422,
    ErrorCode.UNAUTHENTICATED: 401,
    ErrorCode.TOKEN_EXPIRED: 401,
    ErrorCode.TOKEN_INVALID: 401,
    ErrorCode.FORBIDDEN: 403,
    ErrorCode.TENANT_MISMATCH: 403,
    ErrorCode.RESOURCE_NOT_OWNED: 403,
    ErrorCode.POLICY_VIOLATION: 422,
    ErrorCode.QUOTA_EXCEEDED: 429,
    ErrorCode.CAPABILITY_DISABLED: 422,
    ErrorCode.CONFLICT: 409,
    ErrorCode.ALREADY_EXISTS: 409,
    ErrorCode.ALREADY_TERMINAL: 409,
    ErrorCode.OPTIMISTIC_LOCK_FAILURE: 409,
    ErrorCode.NOT_FOUND: 404,
    ErrorCode.DEADLINE_EXCEEDED: 504,
    ErrorCode.TOOL_TIMEOUT: 504,
    ErrorCode.UNKNOWN_SIDE_EFFECT: 500,
    ErrorCode.EXTERNAL_DEPENDENCY_FAILED: 502,
    ErrorCode.INTERNAL_ERROR: 500,
}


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


# HTTP 状态码 → 统一错误码。路由里 `raise HTTPException` 也要落进同一套格式，
# 否则调用方会在 `{code,message,request_id}` 与 `{detail}` 之间二选一。
_CODE_BY_HTTP_STATUS: dict[int, str] = {
    400: "VALIDATION_ERROR",
    401: "UNAUTHENTICATED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    413: "PAYLOAD_TOO_LARGE",
    415: "UNSUPPORTED_MEDIA_TYPE",
    422: "VALIDATION_ERROR",
    429: "RATE_LIMITED",
    500: "INTERNAL_ERROR",
    502: "EXTERNAL_DEPENDENCY_FAILED",
    503: "SERVICE_UNAVAILABLE",
    504: "DEADLINE_EXCEEDED",
}


async def handle_http_exception(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    """把路由层的 ``raise HTTPException(detail=...)`` 收敛成统一 ErrorResponse。

    不改变状态码，只统一响应体；``headers``（如 429 的 Retry-After）原样保留。
    """
    rid = _request_id(request)
    status_code = exc.status_code
    code = _CODE_BY_HTTP_STATUS.get(status_code, "HTTP_ERROR")
    detail = exc.detail
    message = detail if isinstance(detail, str) else "请求未能完成"
    if status_code >= 500:
        LOGGER.error(
            "请求以 HTTP 异常结束",
            extra={"request_id": rid, "path": request.url.path, "status": status_code},
        )
    return JSONResponse(
        status_code=status_code,
        content=_make_error(code, message, rid),
        headers=getattr(exc, "headers", None),
    )


async def handle_validation_error(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """请求体/查询参数不符合 DTO 时返回 422，格式与领域错误一致。

    只回第一个错误的定位与原因：调用方需要知道改哪个字段，不需要整棵错误树。
    原始输入刻意不回显，避免把用户提交的敏感值写进错误信息与日志。
    """
    rid = _request_id(request)
    errors = exc.errors()
    first = errors[0] if errors else {}
    loc = ".".join(str(part) for part in first.get("loc", ()) if part != "body")
    reason = str(first.get("msg", "参数校验失败"))
    message = f"请求参数不合法：{loc} {reason}".strip() if loc else f"请求参数不合法：{reason}"
    LOGGER.info(
        "请求参数校验失败",
        extra={
            "request_id": rid,
            "path": request.url.path,
            "error_fields": [loc] if loc else [],
        },
    )
    return JSONResponse(
        status_code=422,
        content=_make_error("VALIDATION_ERROR", message, rid),
    )
