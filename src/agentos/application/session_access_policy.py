"""会话数据可见范围与访问判定。

数据权限在 AgentOS 侧的执行点只有一个：会话。工具调用只受权限码约束
（角色在 chat-auth 已摊平成权限码），而「能看哪些会话」属于行级数据权限，
由 chat-auth 同步来的授权副本决定。

规则与快照保持一致：本人创建的一律可见；其余要求会话所属账号的部门落在
查看者的可见部门内；不受限制时全部可见。副本里没有该账号时只放行本人，
绝不退化成租户全量。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

from agentos.application.authorization_cache import AuthorizationSnapshotCache
from agentos.domain.errors import NotFoundError
from agentos.domain.ports import UnitOfWork
from agentos.domain.session import SessionViewerScope
from agentos.domain.tool_authorization import SYSTEM_CODE


def resolve_viewer_scope_cached(
    cache: AuthorizationSnapshotCache, *, tenant_id: str, user_id: str
) -> SessionViewerScope | None:
    """从进程内缓存解析查看者范围；该租户未加载时返回 None（回退查库）。

    「缓存里没有该用户」与「租户未加载」语义不同：前者意味着确实无角色，
    按「仅本人」兜底；后者必须回库，否则新租户在同步完成前会被错误放宽。
    """
    if not cache.has_tenant(tenant_id):
        return None
    subject = cache.scope_for(tenant_id, user_id)
    if subject is None:
        return SessionViewerScope.owner_only(user_id)
    return SessionViewerScope(
        user_id=user_id,
        unrestricted=subject.unrestricted,
        dept_ids=subject.dept_ids,
    )


async def resolve_viewer_scope(
    uow: UnitOfWork, *, tenant_id: str, user_id: str
) -> SessionViewerScope:
    """从授权副本解析查看者的可见范围；副本缺失时按「仅本人」兜底。"""
    subject = await uow.authorization_snapshot.subject(tenant_id, SYSTEM_CODE, user_id)
    if subject is None:
        return SessionViewerScope.owner_only(user_id)
    return SessionViewerScope(
        user_id=user_id,
        unrestricted=subject.unrestricted,
        dept_ids=subject.dept_ids,
    )


class SessionAccessPolicy:
    """用户侧会话访问的统一判定入口。

    查看者范围优先取缓存（零 IO）；会话行本身仍要查库（「会话所属账号的
    部门」是行级数据，没法预先缓存）。
    """

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        cache: AuthorizationSnapshotCache | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._cache = cache

    async def require_visible(self, *, tenant_id: str, user_id: str, session_id: uuid.UUID) -> None:
        """会话不可见时抛出 NotFoundError。

        统一返回 404 而不是 403：403 会泄露「这个 id 存在但不属于你」，
        攻击者可以据此枚举租户内的会话。
        """
        scope: SessionViewerScope | None = None
        if self._cache is not None:
            scope = resolve_viewer_scope_cached(
                self._cache, tenant_id=tenant_id, user_id=user_id
            )
        async with self._uow_factory() as uow:
            if scope is None:
                scope = await resolve_viewer_scope(uow, tenant_id=tenant_id, user_id=user_id)
            visible = await uow.sessions.is_visible(
                session_id,
                tenant_id,
                scope,
                system_code=SYSTEM_CODE,
            )
        if not visible:
            raise NotFoundError("Session", str(session_id))
