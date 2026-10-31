"""租户状态守卫：被暂停或删除的租户不得继续调用业务接口。

背景：``TenantManager.suspend_tenant`` 只是把 ``tenants.status`` 改成
``suspended``，认证链路（JWT 验签 → Principal → 路由依赖）从不读这张表——
于是「暂停期间 API 调用均被拒绝」这句承诺在代码里并不成立，旧令牌照样能建
会话、跑任务。

这里补上入口校验。两个刻意的设计：

1. **注册表里没有该租户时放行**。单库部署或历史数据可能压根没有 ``tenants``
   行，此时没有任何「被暂停」的事实可言；按 fail-closed 拒绝会让所有存量租户
   一起失效。有行才按行判定。
2. **平台哨兵租户与平台管理员不看状态**。管理面必须能在租户被暂停时把它恢复，
   否则暂停就是单向操作。

缓存：每个租户 TTL 30 秒。暂停/恢复/删除会调 ``invalidate``，所以正常情况下
立即生效；TTL 只是多副本部署下其它进程的兜底窗口。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.domain.errors import ForbiddenError
from agentos.domain.tenant import TenantStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

PLATFORM_TENANT_ID = "__platform__"
_DEFAULT_TTL_SECONDS = 30.0

UowFactory = Callable[[], "UnitOfWork"]


class TenantStatusGuard:
    """按租户注册表状态拒绝请求；带 TTL 缓存与显式失效。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        ttl_seconds: float = _DEFAULT_TTL_SECONDS,
    ) -> None:
        self._uow_factory = uow_factory
        self._ttl_seconds = ttl_seconds
        # tenant_id -> (是否可用, 过期时间)；False 表示 suspended/deleted。
        self._cache: dict[str, tuple[bool, float]] = {}

    async def ensure_active(self, tenant_id: str) -> None:
        """租户不可用时抛 ForbiddenError（403）。"""
        if not tenant_id or tenant_id == PLATFORM_TENANT_ID:
            return
        if await self._is_active(tenant_id):
            return
        LOGGER.warning("拒绝来自不可用租户的请求", extra={"tenant_id": tenant_id})
        # 用领域错误而不是认证层的 AuthorizationError：后者的响应文案是固定的
        # 「权限不足」，运维看不出是被暂停了还是缺权限。
        raise ForbiddenError("租户当前不可用（已暂停或已删除），请联系平台管理员")

    def invalidate(self, tenant_id: str) -> None:
        """状态变更后立即失效缓存，让暂停/恢复在本进程内马上生效。"""
        self._cache.pop(tenant_id, None)

    def invalidate_all(self) -> None:
        self._cache.clear()

    async def _is_active(self, tenant_id: str) -> bool:
        now = time.monotonic()
        cached = self._cache.get(tenant_id)
        if cached is not None and cached[1] > now:
            return cached[0]
        active = await self._lookup(tenant_id)
        self._cache[tenant_id] = (active, now + self._ttl_seconds)
        return active

    async def _lookup(self, tenant_id: str) -> bool:
        """查注册表；查询失败按可用处理（与「没有行」同语义，见模块说明）。"""
        try:
            async with self._uow_factory() as uow:
                tenant = await uow.tenants.get_by_slug(tenant_id)
        except Exception:
            LOGGER.exception("租户状态查询失败，按可用处理", extra={"tenant_id": tenant_id})
            return True
        if tenant is None:
            return True
        return tenant.status == TenantStatus.ACTIVE
