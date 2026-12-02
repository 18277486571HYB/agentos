"""OS 基座工具授权服务：工具侧的范围配置与执行期判定。

用户侧的权限不在这里。谁拥有哪个权限码由 chat-auth 决定，AgentOS 只保存
授权副本；本服务维护的是「工具一侧」的约束，并在执行期把两边求交。

判定口径只有一处——``grant_authorized_names.sql``（通过
``uow.tool_auth.authorized_names`` 调用）。会话闸门与运行时闸门都走它，避免
两套逻辑漂移。默认拒绝：

    可用 = ① ACTIVE ∧ ② 未被租户下线
           ∧ ( ③ 工具未限部门 ∨ 数据范围不限 ∨ 部门有交集 )
           ∧ ( ④ 工具未限角色 ∨ 角色有交集 )

三道闸门：
- 会话创建/更新（闸门 1）：配置里的工具必须是可用集合的子集，超出即整体拒绝，
  不静默裁剪——用户需要知道哪个工具没被授权。
- 运行时每轮加载（闸门 2）：按当时授权状态重新过滤，撤销后下一轮即失效。
- 接口入口（闸门 3）：权限码由 ``permission_guard`` 单独判定。
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.application.authorization_cache import AuthorizationSnapshotCache
from agentos.domain.errors import ForbiddenError, InvalidArgumentError
from agentos.domain.tool_authorization import SYSTEM_CODE, ToolGrantAction

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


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
    allowed = await uow.tool_auth.authorized_names(
        tenant_id, user_id, wanted, system_code=SYSTEM_CODE
    )
    denied = tuple(name for name in wanted if name not in allowed)
    if denied:
        raise ForbiddenError(
            "以下工具未获授权：「" + "、".join(denied) + "」，请先在控制台为当前用户开通",
            denials=denied,
            source="tool_authorization",
        )


class ToolAuthorizationService:
    """OS 基座工具授权：判定、查询与变更（变更写审计）。

    判定（``filter_allowed`` / ``assert_tools_allowed``）优先走进程内缓存：
    用户侧结论来自授权快照缓存，工具侧范围来自本服务维护的范围缓存。
    未命中（进程刚启动、租户未同步）才回退查库。管理端变更（set_dept_scope /
    set_role_scope）提交事务后立即刷新缓存，本实例的后续判定马上可见。
    """

    def __init__(
        self,
        *,
        uow_factory: UowFactory,
        cache: AuthorizationSnapshotCache | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._cache = cache

    # ── 判定 ──────────────────────────────────────────

    async def filter_allowed(
        self, *, tenant_id: str, user_id: str, tool_names: list[str]
    ) -> set[str]:
        """返回 tool_names 中该用户当前确实可用的工具名（运行时闸门）。

        判定规则与 ``grant_authorized_names.sql`` 一致，只是把「用户侧数据」
        换成缓存读取；工具侧范围未命中缓存时整单回退查库，保证不会因缓存
        缺失而放宽。
        """
        wanted = list(dict.fromkeys(tool_names))
        if not wanted:
            return set()

        if self._cache is not None:
            cached = await self._filter_allowed_cached(
                tenant_id, user_id, wanted
            )
            if cached is not None:
                return cached

        async with self._uow_factory() as uow:
            return await uow.tool_auth.authorized_names(
                tenant_id, user_id, wanted, system_code=SYSTEM_CODE
            )

    async def _filter_allowed_cached(
        self, tenant_id: str, user_id: str, wanted: list[str]
    ) -> set[str] | None:
        """缓存路径的完整判定；任一数据未命中即返回 None（回退查库）。

        返回 None 而不是部分结果：判定必须整单要么走缓存、要么走库，
        两边混用会出现「一部分用旧缓存、一部分用新库」的错位。
        """
        assert self._cache is not None
        subject = self._cache.scope_for(tenant_id, user_id)
        if subject is None:
            # 该用户不在快照里：可能是没同步，也可能确实无角色。
            # 无法区分，回库判定——库里的 SQL 同样会给出拒绝结果。
            return None
        if subject.unrestricted:
            # 数据范围不限时部门闸恒过，但角色闸仍要看配置。
            pass

        scoped: list[str] = []
        for name in wanted:
            scopes = self._cache.tool_scope(tenant_id, name)
            if scopes is None:
                return None
            role_codes, dept_ids = scopes
            if role_codes and not (role_codes & set(subject.role_codes)):
                continue
            if dept_ids and not subject.unrestricted and not (dept_ids & set(subject.dept_ids)):
                continue
            scoped.append(name)
        return set(scoped)

    async def ensure_tools_allowed(
        self, *, tenant_id: str, user_id: str, tool_names: list[str]
    ) -> None:
        """要求 tool_names 全部可用；任一未授权即整体拒绝（会话闸门）。"""
        async with self._uow_factory() as uow:
            await assert_tools_allowed(
                uow, tenant_id=tenant_id, user_id=user_id, tool_names=tool_names
            )

    # ── 查询 ──────────────────────────────────────────

    async def list_dept_scope(self, *, tenant_id: str, tool_name: str) -> list[str]:
        """返回工具的部门范围；空列表表示不限定部门。"""
        _require(tool_name, "tool_name")
        async with self._uow_factory() as uow:
            return await uow.tool_auth.list_dept_scope(tenant_id, tool_name)

    async def set_dept_scope(
        self,
        *,
        tenant_id: str,
        tool_name: str,
        dept_ids: list[str],
        actor: str = "",
        reason: str = "",
    ) -> None:
        """整体替换工具的数据可见部门；传空列表表示取消限定。

        部门范围与权限码是两道独立的闸：权限码决定「能不能用这个工具」，
        部门范围决定「在哪些部门的可见数据上可用」。两者都通过才放行。
        """
        _require(tool_name, "tool_name")
        normalized = list(dict.fromkeys(dept for dept in dept_ids if dept))
        async with self._uow_factory() as uow:
            old = await uow.tool_auth.list_dept_scope(tenant_id, tool_name)
            await uow.tool_auth.replace_dept_scope(tenant_id, tool_name, normalized)
            await uow.tool_auth.record_audit(
                tenant_id,
                tool_name,
                ToolGrantAction.DEPT_SCOPE,
                old_value={"deptIds": old},
                new_value={"deptIds": normalized},
                actor=actor,
                reason=reason,
            )
            await uow.commit()
        if self._cache is not None:
            roles = await self._safe_list_role_scope(tenant_id, tool_name)
            self._cache.set_tool_scope(
                tenant_id, tool_name, role_codes=roles, dept_ids=normalized
            )

    async def list_role_scope(self, *, tenant_id: str, tool_name: str) -> list[str]:
        """返回工具的角色范围；空列表表示不限定角色。"""
        _require(tool_name, "tool_name")
        async with self._uow_factory() as uow:
            return await uow.tool_auth.list_role_scope(tenant_id, tool_name)

    async def set_role_scope(
        self,
        *,
        tenant_id: str,
        tool_name: str,
        role_codes: list[str],
        actor: str = "",
        reason: str = "",
    ) -> None:
        """整体替换工具的角色范围；传空列表表示取消限定。

        角色编码与 chat-auth 的 {@code auth_role.role_code} 一致：角色按应用隔离，
        下游只按编码匹配，不依赖 chat-auth 的内部主键。
        """
        _require(tool_name, "tool_name")
        normalized = list(dict.fromkeys(code for code in role_codes if code))
        async with self._uow_factory() as uow:
            old = await uow.tool_auth.list_role_scope(tenant_id, tool_name)
            await uow.tool_auth.replace_role_scope(tenant_id, tool_name, normalized)
            await uow.tool_auth.record_audit(
                tenant_id,
                tool_name,
                ToolGrantAction.ROLE_SCOPE,
                old_value={"roleCodes": old},
                new_value={"roleCodes": normalized},
                actor=actor,
                reason=reason,
            )
            await uow.commit()
        if self._cache is not None:
            depts = await self._safe_list_dept_scope(tenant_id, tool_name)
            self._cache.set_tool_scope(
                tenant_id, tool_name, role_codes=normalized, dept_ids=depts
            )

    async def _safe_list_role_scope(self, tenant_id: str, tool_name: str) -> list[str]:
        """变更后回读另一半范围以刷新缓存；失败时清掉该条目，宁可回库。"""
        try:
            return await self.list_role_scope(tenant_id=tenant_id, tool_name=tool_name)
        except Exception:
            if self._cache is not None:
                self._cache.clear_tool_scope(tenant_id, tool_name)
            return []

    async def _safe_list_dept_scope(self, tenant_id: str, tool_name: str) -> list[str]:
        """同上，角色范围变更后回读部门范围。"""
        try:
            return await self.list_dept_scope(tenant_id=tenant_id, tool_name=tool_name)
        except Exception:
            if self._cache is not None:
                self._cache.clear_tool_scope(tenant_id, tool_name)
            return []


def _require(value: str, field: str) -> None:
    if not value or not value.strip():
        raise InvalidArgumentError(f"{field} 不能为空", field=field)
