"""OS 基座工具授权服务：谁可以使用哪些内部工具。

这是 AgentOS 自己的权限管理，与 chat-auth 的业务授权无关：chat-auth 决定
「这个人能不能进业务系统」，本服务决定「这个人发起的会话能不能用到某个插件」。

判定口径只有一处——``grant_authorized_names.sql``（通过
``uow.tool_auth.authorized_names`` 调用）。会话闸门与运行时闸门都走它，避免
两套逻辑漂移。默认拒绝：

    可用 = ① ACTIVE ∧ ② 未被租户下线
           ∧ ( ③ visibility='public' ∨ ④ 存在 (tenant, user, tool_name) 授权 )

两道闸门：
- 会话创建/更新（闸门 1）：配置里的工具必须是可用集合的子集，超出即整体拒绝，
  不静默裁剪——用户需要知道哪个工具没被授权。
- 运行时每轮加载（闸门 2）：按当时授权状态重新过滤，撤销后下一轮即失效。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from agentos.domain.errors import ForbiddenError, InvalidArgumentError, NotFoundError
from agentos.domain.tool import ToolVisibility
from agentos.domain.tool_authorization import ToolGrant, ToolGrantAction

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


class VisibilitySyncPort(Protocol):
    """把内置工具的平台级可见范围传播到其它库（分库模式专用）。"""

    async def fan_out(self, *, tool_name: str, visibility: ToolVisibility) -> int: ...


async def assert_tools_allowed(
    uow: UnitOfWork,
    *,
    tenant_id: str,
    user_id: str,
    tool_names: list[str],
) -> None:
    """在调用方已有的事务内校验工具授权；未授权即抛 ForbiddenError。

    独立成函数是为了让持有 UoW 实例的用例（如 SessionApplicationService）在
    自己的事务里直接校验，避免为一次判定再开一个事务、产生判定与写入之间的竞态。
    """
    wanted = list(dict.fromkeys(tool_names))
    if not wanted:
        return
    allowed = await uow.tool_auth.authorized_names(tenant_id, user_id, wanted)
    denied = tuple(name for name in wanted if name not in allowed)
    if denied:
        raise ForbiddenError(
            "以下工具未获授权：「" + "、".join(denied) + "」，请先在控制台为当前用户开通",
            denials=denied,
            source="tool_authorization",
        )


class ToolAuthorizationService:
    """OS 基座工具授权：判定、查询与变更（变更写审计）。"""

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        visibility_sync: VisibilitySyncPort | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._visibility_sync = visibility_sync

    # ── 判定 ──────────────────────────────────────────

    async def filter_allowed(
        self, *, tenant_id: str, user_id: str, tool_names: list[str]
    ) -> set[str]:
        """返回 tool_names 中该用户当前确实可用的工具名（运行时闸门）。"""
        wanted = list(dict.fromkeys(tool_names))
        if not wanted:
            return set()
        async with self._uow_factory() as uow:
            return await uow.tool_auth.authorized_names(tenant_id, user_id, wanted)

    async def ensure_tools_allowed(
        self, *, tenant_id: str, user_id: str, tool_names: list[str]
    ) -> None:
        """要求 tool_names 全部可用；任一未授权即整体拒绝（会话闸门）。"""
        async with self._uow_factory() as uow:
            await assert_tools_allowed(
                uow, tenant_id=tenant_id, user_id=user_id, tool_names=tool_names
            )

    # ── 查询 ──────────────────────────────────────────

    async def list_grants(
        self,
        *,
        tenant_id: str,
        user_id: str | None = None,
        tool_name: str | None = None,
    ) -> list[ToolGrant]:
        async with self._uow_factory() as uow:
            return await uow.tool_auth.list_grants(
                tenant_id, user_id=user_id, tool_name=tool_name
            )

    # ── 变更（写审计） ────────────────────────────────

    async def grant(
        self,
        *,
        tenant_id: str,
        user_id: str,
        tool_name: str,
        actor: str = "",
        reason: str = "",
    ) -> None:
        """授予某用户使用某个内部工具的权限（幂等，重复授予不报错）。"""
        _require(user_id, "user_id")
        _require(tool_name, "tool_name")
        async with self._uow_factory() as uow:
            await uow.tool_auth.upsert_grant(
                tenant_id, user_id, tool_name, granted_by=actor, reason=reason
            )
            await uow.tool_auth.record_audit(
                tenant_id,
                tool_name,
                ToolGrantAction.GRANT,
                user_id=user_id,
                new_value={"tool_name": tool_name},
                actor=actor,
                reason=reason,
            )
            await uow.commit()

    async def revoke(
        self,
        *,
        tenant_id: str,
        user_id: str,
        tool_name: str,
        actor: str = "",
        reason: str = "",
    ) -> bool:
        """撤销授权；返回 False 表示本来就没有这条授权（不发审计）。"""
        _require(user_id, "user_id")
        _require(tool_name, "tool_name")
        async with self._uow_factory() as uow:
            removed = await uow.tool_auth.delete_grant(tenant_id, user_id, tool_name)
            if not removed:
                return False
            await uow.tool_auth.record_audit(
                tenant_id,
                tool_name,
                ToolGrantAction.REVOKE,
                user_id=user_id,
                old_value={"tool_name": tool_name},
                actor=actor,
                reason=reason,
            )
            await uow.commit()
        return True

    async def set_visibility(
        self,
        *,
        tenant_id: str,
        tool_name: str,
        visibility: ToolVisibility,
        actor: str = "",
        reason: str = "",
    ) -> None:
        """调整工具可见范围：public 对全体开放，internal 需逐个授权。

        平台内置工具在分库部署下每个租户库各有一份 ``__platform__`` 行，因此
        当前库写完后要用 ``visibility_sync`` 传播到其它库——否则各租户会看到
        互相矛盾的可见范围。租户自有插件工具不会被传播（其它库没有这些行）。
        """
        _require(tool_name, "tool_name")
        async with self._uow_factory() as uow:
            affected = await uow.tool_auth.set_visibility(tenant_id, tool_name, visibility)
            if affected == 0:
                raise NotFoundError("Tool", tool_name)
            await uow.tool_auth.record_audit(
                tenant_id,
                tool_name,
                ToolGrantAction.VISIBILITY,
                new_value={"visibility": visibility.value},
                actor=actor,
                reason=reason,
            )
            await uow.commit()
        if self._visibility_sync is not None:
            await self._visibility_sync.fan_out(tool_name=tool_name, visibility=visibility)


def _require(value: str, field: str) -> None:
    if not value or not value.strip():
        raise InvalidArgumentError(f"{field} 不能为空", field=field)
