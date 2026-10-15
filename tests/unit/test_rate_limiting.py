"""每租户令牌桶限流单元测试。"""

from __future__ import annotations

import pytest

from agentos.infrastructure.throttling.dependency import (
    RateLimitExceededError,
    enforce,
    rate_limit_response,
)
from agentos.infrastructure.throttling.token_bucket import (
    TokenBucketRateLimiter,
    retry_after_seconds,
)
from agentos.security.ports import Principal


def _principal(tenant_id: str = "tenant-a") -> Principal:
    return Principal(
        tenant_id=tenant_id,
        user_id="user-1",
    )


def test_bucket_allows_burst_then_blocks() -> None:
    limiter = TokenBucketRateLimiter(per_minute=60, burst=3)
    # 突发额度 3 个
    assert limiter.acquire("t") == 0.0
    assert limiter.acquire("t") == 0.0
    assert limiter.acquire("t") == 0.0
    # 第 4 个被拒：等待约 1 秒（60/min = 1/s）
    wait = limiter.acquire("t")
    assert 0 < wait <= 1.5


def test_tenants_are_isolated() -> None:
    limiter = TokenBucketRateLimiter(per_minute=60, burst=1)
    assert limiter.acquire("tenant-a") == 0.0
    assert limiter.acquire("tenant-a") > 0
    # tenant-b 的桶独立，不受影响
    assert limiter.acquire("tenant-b") == 0.0


def test_refill_over_time() -> None:
    import time

    limiter = TokenBucketRateLimiter(per_minute=6000, burst=1)  # 100/s 快速回填
    assert limiter.acquire("t") == 0.0
    assert limiter.acquire("t") > 0
    time.sleep(0.03)  # 30ms ≈ 3 个令牌
    assert limiter.acquire("t") == 0.0


def test_default_capacity_equals_per_minute() -> None:
    limiter = TokenBucketRateLimiter(per_minute=120)
    assert limiter.capacity == 120.0
    assert limiter.rate_per_second == pytest.approx(2.0)


def test_invalid_config_rejected() -> None:
    with pytest.raises(ValueError, match="per_minute"):
        TokenBucketRateLimiter(per_minute=0)
    with pytest.raises(ValueError, match="burst"):
        TokenBucketRateLimiter(per_minute=10, burst=0)


def test_retry_after_ceiling_and_floor() -> None:
    assert retry_after_seconds(0.2) == 1
    assert retry_after_seconds(2.0) == 2
    assert retry_after_seconds(2.1) == 3


def test_enforce_passthrough_when_no_limiter() -> None:
    # 未配置限流：None 直接放行，不抛
    enforce(_principal(), None)


def test_enforce_raises_with_retry_after() -> None:
    limiter = TokenBucketRateLimiter(per_minute=60, burst=1)
    enforce(_principal("tenant-x"), limiter)
    with pytest.raises(RateLimitExceededError) as exc_info:
        enforce(_principal("tenant-x"), limiter)
    assert exc_info.value.retry_after_seconds >= 1


def test_rate_limit_response_shape() -> None:
    class _State:
        request_id = "rid-1"

    class _Request:
        state = _State()

    response = rate_limit_response(_Request(), RateLimitExceededError(3))  # type: ignore[arg-type]
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "3"
    import json

    body = json.loads(response.body.decode("utf-8"))
    assert body["code"] == "RATE_LIMITED"
    assert body["request_id"] == "rid-1"
