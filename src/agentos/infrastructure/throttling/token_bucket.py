"""每租户令牌桶限流器（进程内实现，零依赖）。

规则：
- 算法：每租户一个令牌桶。容量 = burst（突发额度），速率 = per_minute/60
  （持续速率）。acquire() 拿到令牌返回 0；桶空返回建议的重试等待秒数。
- 单进程语义：状态在进程内存。多副本部署时每个副本各自限流（实际额度
  ≈ 配置 × 副本数）；需要全局精确配额时换 Redis 实现，接口不变。
- 防内存膨胀：桶字典超过上限时清理长时间（缺省 1 小时）未活动的租户。
- 线程安全：单事件循环内调用为主，仍以锁保护，允许后台线程调用。
"""

from __future__ import annotations

import math
import threading
import time


class TokenBucketRateLimiter:
    """按租户的令牌桶限流器。"""

    def __init__(
        self,
        *,
        per_minute: int,
        burst: int | None = None,
        max_tenants: int = 10_000,
        idle_prune_seconds: float = 3600.0,
    ) -> None:
        if per_minute <= 0:
            raise ValueError("per_minute 必须大于 0（关闭限流请不构建本实例）")
        if burst is not None and burst <= 0:
            raise ValueError("burst 必须大于 0")
        self._rate_per_second = per_minute / 60.0
        self._capacity = float(burst if burst is not None else per_minute)
        self._max_tenants = max_tenants
        self._idle_prune_seconds = idle_prune_seconds
        # (tokens, last_refill_monotonic) 按租户
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()

    @property
    def rate_per_second(self) -> float:
        return self._rate_per_second

    @property
    def capacity(self) -> float:
        return self._capacity

    def acquire(self, tenant_id: str) -> float:
        """尝试取一个令牌；返回 0 表示放行，>0 为建议的 Retry-After 秒数。"""
        now = time.monotonic()
        with self._lock:
            self._refill(tenant_id, now)
            tokens, _ = self._buckets[tenant_id]
            if tokens >= 1.0:
                self._buckets[tenant_id] = (tokens - 1.0, now)
                return 0.0
            deficit = 1.0 - tokens
            return deficit / self._rate_per_second

    def _refill(self, tenant_id: str, now: float) -> None:
        entry = self._buckets.get(tenant_id)
        if entry is None:
            if len(self._buckets) >= self._max_tenants:
                self._prune_idle(now)
            self._buckets[tenant_id] = (self._capacity, now)
            return
        tokens, last = entry
        elapsed = now - last
        if elapsed <= 0:
            return
        refilled = min(self._capacity, tokens + elapsed * self._rate_per_second)
        self._buckets[tenant_id] = (refilled, now)

    def _prune_idle(self, now: float) -> None:
        """清掉超过 idle 阈值未活动的桶；仍超上限时丢弃最早更新的桶。"""
        stale = [
            tenant
            for tenant, (_, last) in self._buckets.items()
            if now - last > self._idle_prune_seconds
        ]
        for tenant in stale:
            del self._buckets[tenant]
        if len(self._buckets) >= self._max_tenants:
            oldest = min(self._buckets, key=lambda t: self._buckets[t][1])
            del self._buckets[oldest]


def retry_after_seconds(deficit_seconds: float) -> int:
    """把浮点等待秒数转成 Retry-After 头的整数秒（向上取整，至少 1）。"""
    return max(1, math.ceil(deficit_seconds))
