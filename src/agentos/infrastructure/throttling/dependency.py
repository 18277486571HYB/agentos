"""每租户入口限流：认证后的 FastAPI 依赖。

为什么是依赖而不是 ASGI 中间件：限流键必须取**已验证**的租户
（principal.tenant_id），只有路由认证依赖（get_principal）拿得到；
ASGI 中间件层只有未验证的 JWT，伪造租户头即可绕过。

接入方式：api_factory 在 create_app 时把本模块的 enforce 包装进
各路由模块的 get_principal（见 bootstrap/rate_limit_runtime）。

超限响应：429 + 统一 ErrorResponse 格式 + Retry-After 秒。
公开路径（/health、/metrics）不限流。
"""

from __future__ import annotations

import logging

from fastapi.responses import JSONResponse

from agentos.infrastructure.throttling.token_bucket import (
    TokenBucketRateLimiter,
    retry_after_seconds,
)
from agentos.security.ports import Principal

LOGGER = logging.getLogger(__name__)

_LIMITED_LOG_INTERVAL_SECONDS = 10.0
_last_limit_log: dict[str, float] = {}


def enforce(principal: Principal, limiter: TokenBucketRateLimiter | None) -> None:
    """按租户取令牌；桶空时抛 RateLimitExceededError（由路由层映射 429）。

    limiter 为 None（未配置限流）时直接放行。
    """
    if limiter is None:
        return
    wait = limiter.acquire(principal.tenant_id)
    if wait > 0:
        import time

        now = time.monotonic()
        last = _last_limit_log.get(principal.tenant_id, 0.0)
        if now - last >= _LIMITED_LOG_INTERVAL_SECONDS:
            _last_limit_log[principal.tenant_id] = now
            LOGGER.warning(
                "租户请求被限流",
                extra={
                    "tenant_id": principal.tenant_id,
                    "retry_after_seconds": retry_after_seconds(wait),
                },
            )
        raise RateLimitExceededError(retry_after_seconds(wait))


class RateLimitExceededError(Exception):
    """超过租户限流额度。携带 Retry-After 秒数。"""

    def __init__(self, retry_after_seconds: int) -> None:
        self.retry_after_seconds = retry_after_seconds
        super().__init__(f"请求过于频繁，请 {retry_after_seconds} 秒后重试")


def rate_limit_response(request: object, exc: RateLimitExceededError) -> JSONResponse:
    """把限流异常映射为 429 响应（统一 ErrorResponse + Retry-After）。"""
    import uuid as _uuid

    request_id = getattr(request, "state", None)
    rid = getattr(request_id, "request_id", None) or str(_uuid.uuid4())
    return JSONResponse(
        status_code=429,
        headers={"Retry-After": str(exc.retry_after_seconds)},
        content={
            "code": "RATE_LIMITED",
            "message": f"请求过于频繁，请 {exc.retry_after_seconds} 秒后重试",
            "request_id": rid,
        },
    )
