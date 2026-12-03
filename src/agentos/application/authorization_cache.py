"""进程内授权缓存。

授权快照同步到本地表后，再把展开结果放进这个内存缓存，使接口鉴权与工具
准入都是纯内存比对，不再每次开事务查库。

为什么需要它：一次 Agent 循环可能连续调用十几个工具，若每次都开 UoW 查
``authorization_snapshot_grants``，数据库往返会成为执行路径上的固定成本。
授权数据是低频变更的只读集合，适合常驻内存。

一致性：
- 写入方只有快照同步服务（启动同步 / Redis 通知 / 周期对账），每次整体替换
  某租户的条目，不做增量。
- 读取方只见某一时刻的完整集合，不会读到半新半旧的状态。
- 未命中时由调用方回退查库——进程刚启动或租户新增时缓存可能尚未填充。

线程/协程安全：asyncio 单线程事件循环下，字典的「整体替换」是原子的；
替换时先构造新字典再赋值，避免读方看到正在填充的中间状态。
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime

from agentos.domain.authorization_snapshot import (
    AuthorizationContext,
    AuthorizationSnapshotSubject,
)
from agentos.domain.tool_authorization import ToolScopePair

# key: (tenant_id, user_id) -> 权限码集合 / 授权主体
_CacheKey = tuple[str, str]


class AuthorizationSnapshotCache:
    """租户授权快照的进程内缓存。

    缓存三类数据：
    - grants：用户 × 权限码（接口闸、工具权限码闸）
    - subjects：用户的数据可见范围（会话可见性、工具部门/角色闸）
    - tool_scopes：工具侧的角色/部门范围配置（工具准入判定用）

    tool_scopes 由 ToolAuthorizationService 在变更后主动写入；快照同步只
    刷新前两类。工具范围不在快照里（它是 AgentOS 自己的配置），但判定同样
    需要内存版本，否则工具闸每次都要查库。
    """

    def __init__(self) -> None:
        self._grants: dict[_CacheKey, frozenset[str]] = {}
        self._subjects: dict[_CacheKey, AuthorizationSnapshotSubject] = {}
        # key: (tenant_id, tool_name) -> (role_codes, dept_ids)
        self._tool_scopes: dict[tuple[str, str], tuple[frozenset[str], frozenset[str]]] = {}
        self._versions: dict[str, int] = {}

    def replace_tenant(
        self,
        tenant_id: str,
        version: int,
        grants: Iterable[tuple[str, str]],
        subjects: Iterable[AuthorizationSnapshotSubject] = (),
    ) -> None:
        """整体替换某租户的授权缓存。

        一次性构造新字典再替换，读方不会看到「删了一半」的中间状态。
        """
        staged: dict[_CacheKey, set[str]] = {}
        for user_id, permission_code in grants:
            staged.setdefault((tenant_id, user_id), set()).add(permission_code)

        staged_subjects = {(tenant_id, subject.user_id): subject for subject in subjects}

        # 先移除该租户的旧条目（内存中按租户分组，规模远小于全量重建）。
        for key in [k for k in self._grants if k[0] == tenant_id]:
            del self._grants[key]
        for key in [k for k in self._subjects if k[0] == tenant_id]:
            del self._subjects[key]
        for key, codes in staged.items():
            self._grants[key] = frozenset(codes)
        for key, subject in staged_subjects.items():
            self._subjects[key] = subject
        self._versions[tenant_id] = version

    def permissions_for(self, tenant_id: str, user_id: str) -> frozenset[str] | None:
        """返回该用户的权限集合；缓存未命中时返回 None（调用方回退查库）。"""
        return self._grants.get((tenant_id, user_id))

    def set_tool_scope(
        self,
        tenant_id: str,
        tool_name: str,
        *,
        role_codes: Iterable[str],
        dept_ids: Iterable[str],
    ) -> None:
        """写入工具侧范围配置（管理端变更后由服务层调用）。"""
        self._tool_scopes[(tenant_id, tool_name)] = (
            frozenset(role_codes),
            frozenset(dept_ids),
        )

    def set_tool_scope_raw(
        self,
        tenant_id: str,
        tool_name: str,
        *,
        role_codes: frozenset[str],
        dept_ids: frozenset[str],
    ) -> None:
        """按已定型的集合写入工具范围（执行闸回库回填时用，避免再次 frozenset）。"""
        self._tool_scopes[(tenant_id, tool_name)] = (role_codes, dept_ids)

    def clear_tool_scope(self, tenant_id: str, tool_name: str) -> None:
        """删除工具范围缓存条目（回读失败时调用，强制后续判定回库）。"""
        self._tool_scopes.pop((tenant_id, tool_name), None)

    def tool_scope(self, tenant_id: str, tool_name: str) -> ToolScopePair | None:
        """返回工具的范围配置；未命中返回 None（调用方回退查库）。

        空集合与未命中语义不同：空集合表示「已加载、不限定」，未命中表示
        「不知道」，调用方必须回库确认，绝不能把未命中当成不限定。
        """
        scopes = self._tool_scopes.get((tenant_id, tool_name))
        if scopes is None:
            return None
        return ToolScopePair(role_codes=scopes[0], dept_ids=scopes[1])

    def scope_for(self, tenant_id: str, user_id: str) -> AuthorizationSnapshotSubject | None:
        """返回该用户的数据可见范围；未配置时返回 None（调用方按「仅本人」兜底）。"""
        return self._subjects.get((tenant_id, user_id))

    def version_for(self, tenant_id: str) -> int | None:
        """返回该租户已加载的快照版本；未加载时为 None。"""
        return self._versions.get(tenant_id)

    def has_tenant(self, tenant_id: str) -> bool:
        """该租户是否已经加载过快照（哪怕没有任何授权行）。"""
        return tenant_id in self._versions

    def build_context(self, tenant_id: str, user_id: str) -> AuthorizationContext | None:
        """从缓存构造 Run 级授权上下文；数据不足时返回 None（调用方回库）。

        「数据不足」指两种情况：租户未加载（进程刚启动、同步没完成）或
        用户不在快照里且无法区分「无角色」与「没同步」。前者必须回库，
        后者缓存也能给出确定结论，但统一回库最简单：库里的 SQL 会给出
        与缓存完全相同的判定，只是慢一点。

        构造出来的 Context 只是某个时刻的只读视图，不回填、不驻留——
        每次构造都是纯读操作，过期由执行闸按 version/TTL 判定。
        """
        if not self.has_tenant(tenant_id):
            return None
        subject = self._subjects.get((tenant_id, user_id))
        permissions = self._grants.get((tenant_id, user_id))
        if subject is None or permissions is None:
            return None
        return AuthorizationContext(
            tenant_id=tenant_id,
            user_id=user_id,
            permissions=permissions,
            subject=subject,
            version=self._versions[tenant_id],
            loaded_at=datetime.now(UTC),
        )

    def clear(self) -> None:
        """清空全部缓存（进程关闭或测试使用）。"""
        self._grants.clear()
        self._subjects.clear()
        self._tool_scopes.clear()
        self._versions.clear()
