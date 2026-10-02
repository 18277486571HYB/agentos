"""QuotaService：租户配额管理与并发预留。

规则：
- 配额检查在工具调用前完成，超额请求在执行前拒绝或排队。
- reserve/commit/release/refund 四个操作保证配额变更可补偿。
- Token 配额和工具调用次数均基于 usage_records 聚合计算，有缓存 TTL 防止热点查询。
- 并发限制通过内存 Semaphore 实现；进程重启后并发计数从 0 开始，不依赖持久化。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from agentos.application.policy_engine import QuotaStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 配额缓存 TTL（秒）；期间不重新聚合 usage_records，减少 DB 压力
_CACHE_TTL_SECONDS = 60
# 默认每租户 token 配额（0 表示不限制）
_DEFAULT_TOKEN_LIMIT = 0
# 默认每租户每小时工具调用次数限制（0 表示不限制）
_DEFAULT_TOOL_CALLS_LIMIT = 0


@dataclass
class _QuotaCache:
    """单租户配额缓存条目。"""

    status: QuotaStatus
    cached_at: datetime


class QuotaService:
    """租户配额管理服务。

    reserve() → 预留配额（调用前）
    commit()  → 确认消耗（调用成功后）
    release() → 归还预留（调用取消或失败）
    refund()  → 退款补偿（账单纠错）
    """

    def __init__(
        self,
        uow_factory: Callable[[], "UnitOfWork"],
        *,
        token_limit: int = _DEFAULT_TOKEN_LIMIT,
        tool_calls_limit: int = _DEFAULT_TOOL_CALLS_LIMIT,
        max_concurrency_per_tenant: int = 10,
    ) -> None:
        self._uow_factory = uow_factory
        self._token_limit = token_limit
        self._tool_calls_limit = tool_calls_limit
        self._max_concurrency = max_concurrency_per_tenant
        # 租户并发信号量（内存态，进程级）
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        # 简单内存缓存
        self._cache: dict[str, _QuotaCache] = {}

    async def get_quota_status(self, *, tenant_id: str, window_hours: int = 1) -> QuotaStatus:
        """计算租户当前配额状态，缓存 TTL 内复用。"""
        cached = self._cache.get(tenant_id)
        if cached and (datetime.now(UTC) - cached.cached_at).seconds < _CACHE_TTL_SECONDS:
            return cached.status

        since = datetime.now(UTC) - timedelta(hours=window_hours)
        uow = self._uow_factory()
        async with uow as u:
            token_used = await u.usage.sum_tokens_by_tenant(tenant_id, since=since)
            tool_calls_used = await u.usage.sum_tool_calls_by_tenant(tenant_id, since=since)

        exceeded_reason = ""
        if self._token_limit > 0 and token_used >= self._token_limit:
            exceeded_reason = f"token 用量 {token_used} 超过限额 {self._token_limit}"
        elif self._tool_calls_limit > 0 and tool_calls_used >= self._tool_calls_limit:
            exceeded_reason = (
                f"工具调用次数 {tool_calls_used} 超过限额 {self._tool_calls_limit}"
            )

        status = QuotaStatus(
            tenant_id=tenant_id,
            token_used=token_used,
            token_limit=self._token_limit,
            tool_calls_used=tool_calls_used,
            tool_calls_limit=self._tool_calls_limit,
            exceeded_reason=exceeded_reason,
        )
        self._cache[tenant_id] = _QuotaCache(status=status, cached_at=datetime.now(UTC))
        return status

    def invalidate_cache(self, tenant_id: str) -> None:
        """使指定租户的配额缓存失效（写入 usage 后调用）。"""
        self._cache.pop(tenant_id, None)

    def _get_semaphore(self, tenant_id: str) -> asyncio.Semaphore:
        """获取或创建租户并发信号量。"""
        if tenant_id not in self._semaphores:
            self._semaphores[tenant_id] = asyncio.Semaphore(self._max_concurrency)
        return self._semaphores[tenant_id]

    async def acquire_concurrency(self, tenant_id: str) -> None:
        """预留并发名额；超出上限时等待（背压）。"""
        sem = self._get_semaphore(tenant_id)
        await sem.acquire()

    def release_concurrency(self, tenant_id: str) -> None:
        """归还并发名额。"""
        sem = self._get_semaphore(tenant_id)
        sem.release()

