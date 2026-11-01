"""QuotaService：租户配额准入（token / 工具调用 / 在途任务）。

职责边界（刻意做小）：只做**准入判断**，不做计费、余额或扣费。

- 限额来自租户级设置（``quota.*``），回落到进程配置；``0`` 表示不限制。
  这样套餐能力可以按租户配置，而 AgentOS 只负责执行。
- token 与工具调用用量取自 append-only 的 ``usage_records``，按小时窗口聚合，
  有短 TTL 缓存，避免每个工具调用都打一次聚合查询。
- 在途任务数取自 ``tasks`` 表的未结束状态，**跨副本**准确，因此不使用进程内
  信号量：信号量只在单副本内有效，会把「套餐并发」做成一个看似存在、实际
  在多副本部署下失效的限制。

已知局限（不假装）：token 缓存窗口内可能略微超出限额，属于「软上限」；真正的
硬上限需要数据库侧原子预留，那部分留给接入方按需扩展。
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from agentos.application.policy_engine import QuotaStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

# 配额缓存 TTL（秒）；期间不重新聚合 usage_records，减少 DB 压力
_CACHE_TTL_SECONDS = 60


@dataclass(frozen=True, slots=True)
class QuotaLimits:
    """某租户当前生效的配额；``0`` 表示该项不限制。"""

    token_limit_per_hour: int = 0
    tool_calls_limit_per_hour: int = 0
    max_inflight_tasks: int = 0


@dataclass(frozen=True, slots=True)
class QuotaOverview:
    """面向调用方与运营的配额快照：已用、上限、剩余与判定结果。"""

    tenant_id: str
    window_hours: int
    token_used: int
    token_limit: int
    tool_calls_used: int
    tool_calls_limit: int
    inflight_tasks: int
    inflight_tasks_limit: int
    exceeded_reason: str
    checked_at: datetime

    @property
    def exceeded(self) -> bool:
        return bool(self.exceeded_reason)

    @staticmethod
    def _remaining(used: int, limit: int) -> int | None:
        return None if limit <= 0 else max(limit - used, 0)

    @property
    def token_remaining(self) -> int | None:
        return self._remaining(self.token_used, self.token_limit)

    @property
    def tool_calls_remaining(self) -> int | None:
        return self._remaining(self.tool_calls_used, self.tool_calls_limit)

    @property
    def inflight_tasks_remaining(self) -> int | None:
        return self._remaining(self.inflight_tasks, self.inflight_tasks_limit)


class QuotaExceededError(Exception):
    """租户配额已用尽；调用方应当拒绝本次执行。"""

    def __init__(self, reason: str, *, retry_after_seconds: int = 60) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retry_after_seconds = retry_after_seconds


@dataclass
class _QuotaCache:
    """单租户配额缓存条目。"""

    status: QuotaStatus
    cached_at: datetime


LimitsResolver = Callable[[str], Awaitable[QuotaLimits]]


class QuotaService:
    """租户配额检查：token、工具调用次数与在途任务数。"""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        *,
        limits: QuotaLimits | None = None,
        limits_resolver: LimitsResolver | None = None,
        window_hours: int = 1,
    ) -> None:
        self._uow_factory = uow_factory
        # 未注入租户级解析器时使用进程级默认限额。
        self._default_limits = limits or QuotaLimits()
        self._limits_resolver = limits_resolver
        self._window_hours = max(1, window_hours)
        self._cache: dict[str, _QuotaCache] = {}

    async def resolve_limits(self, tenant_id: str) -> QuotaLimits:
        """解析租户当前限额：优先租户设置，失败时回落进程默认。"""
        if self._limits_resolver is None:
            return self._default_limits
        try:
            return await self._limits_resolver(tenant_id)
        except Exception:
            LOGGER.exception(
                "租户配额配置解析失败，回落进程默认配额", extra={"tenant_id": tenant_id}
            )
            return self._default_limits

    async def get_quota_status(
        self, *, tenant_id: str, window_hours: int | None = None
    ) -> QuotaStatus:
        """计算租户 token / 工具调用用量，缓存 TTL 内复用。"""
        cached = self._cache.get(tenant_id)
        if cached and (datetime.now(UTC) - cached.cached_at).total_seconds() < _CACHE_TTL_SECONDS:
            return cached.status

        limits = await self.resolve_limits(tenant_id)
        hours = window_hours or self._window_hours
        since = datetime.now(UTC) - timedelta(hours=hours)
        uow = self._uow_factory()
        async with uow as u:
            token_used = await u.usage.sum_tokens_by_tenant(tenant_id, since=since)
            tool_calls_used = await u.usage.sum_tool_calls_by_tenant(tenant_id, since=since)

        exceeded_reason = ""
        if limits.token_limit_per_hour > 0 and token_used >= limits.token_limit_per_hour:
            exceeded_reason = (
                f"token 用量 {token_used} 已达到每小时上限 {limits.token_limit_per_hour}"
            )
        elif (
            limits.tool_calls_limit_per_hour > 0
            and tool_calls_used >= limits.tool_calls_limit_per_hour
        ):
            exceeded_reason = (
                f"工具调用 {tool_calls_used} 次已达到每小时上限 {limits.tool_calls_limit_per_hour}"
            )

        status = QuotaStatus(
            tenant_id=tenant_id,
            token_used=token_used,
            token_limit=limits.token_limit_per_hour,
            tool_calls_used=tool_calls_used,
            tool_calls_limit=limits.tool_calls_limit_per_hour,
            exceeded_reason=exceeded_reason,
        )
        self._cache[tenant_id] = _QuotaCache(status=status, cached_at=datetime.now(UTC))
        return status

    async def count_inflight_tasks(self, tenant_id: str) -> int:
        """统计租户未结束的 Task 数（排队 + 执行中 + 等待输入 + 暂停）。"""
        uow = self._uow_factory()
        async with uow as u:
            return await u.tasks.count_active(tenant_id)

    async def get_quota_overview(
        self, *, tenant_id: str, window_hours: int | None = None
    ) -> QuotaOverview:
        """返回已用 / 上限 / 剩余，供配额查询接口与运营排查使用。"""
        hours = window_hours or self._window_hours
        status = await self.get_quota_status(tenant_id=tenant_id, window_hours=hours)
        limits = await self.resolve_limits(tenant_id)
        inflight = await self.count_inflight_tasks(tenant_id)

        reason = status.exceeded_reason
        if not reason and (limits.max_inflight_tasks > 0 and inflight >= limits.max_inflight_tasks):
            reason = (
                f"在途任务 {inflight} 个已达到上限 {limits.max_inflight_tasks}，"
                "请等待已有任务结束后再提交"
            )

        return QuotaOverview(
            tenant_id=tenant_id,
            window_hours=hours,
            token_used=status.token_used,
            token_limit=status.token_limit,
            tool_calls_used=status.tool_calls_used,
            tool_calls_limit=status.tool_calls_limit,
            inflight_tasks=inflight,
            inflight_tasks_limit=limits.max_inflight_tasks,
            exceeded_reason=reason,
            checked_at=datetime.now(UTC),
        )

    async def ensure_within_quota(self, *, tenant_id: str) -> None:
        """配额已用尽时抛 ``QuotaExceededError``；未配置限额时直接放行。"""
        status = await self.get_quota_status(tenant_id=tenant_id)
        if status.is_exceeded:
            raise QuotaExceededError(status.exceeded_reason)

        limits = await self.resolve_limits(tenant_id)
        if limits.max_inflight_tasks <= 0:
            return
        inflight = await self.count_inflight_tasks(tenant_id)
        if inflight >= limits.max_inflight_tasks:
            raise QuotaExceededError(
                f"在途任务 {inflight} 个已达到上限 {limits.max_inflight_tasks}，"
                "请等待已有任务结束后再提交",
                retry_after_seconds=10,
            )

    def invalidate_cache(self, tenant_id: str) -> None:
        """使指定租户的配额缓存失效（租户配置变更后调用）。"""
        self._cache.pop(tenant_id, None)
