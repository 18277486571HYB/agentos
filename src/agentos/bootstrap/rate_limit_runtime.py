"""限流器实例的进程级引用（与 metrics_runtime 同模式）。

组合根（api_factory）启动时按配置构建 TokenBucketRateLimiter 并设置；
未配置（AGENTOS_RATE_LIMIT_PER_MINUTE=0 或缺省关闭）时保持 None，
各路由认证依赖取到 None 即放行，零开销。
"""

from __future__ import annotations

from agentos.infrastructure.throttling.token_bucket import TokenBucketRateLimiter

_limiter: TokenBucketRateLimiter | None = None


def set_rate_limiter(limiter: TokenBucketRateLimiter | None) -> None:
    global _limiter
    _limiter = limiter


def get_rate_limiter() -> TokenBucketRateLimiter | None:
    return _limiter
