"""授权快照领域值对象。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotState:
    tenant_id: str
    system_code: str
    version: int
    synced_at: datetime
    status: str


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotGrant:
    user_id: str
    permission_code: str
    snapshot_version: int


@dataclass(frozen=True, slots=True)
class AuthorizationSnapshotSubject:
    """单个账号的授权主体：角色编码与数据可见范围，均由 chat-auth 计算后下发。"""

    user_id: str
    dept_id: str | None
    unrestricted: bool
    include_self: bool
    dept_ids: tuple[str, ...]
    role_codes: tuple[str, ...] = ()

    def allows_dept(self, dept_id: str | None) -> bool:
        """该部门是否在可见范围内；未归属部门的数据只有不受限时才可见。"""
        if self.unrestricted:
            return True
        if dept_id is None:
            return False
        return dept_id in self.dept_ids

    def has_any_role(self, role_codes: frozenset[str] | set[str]) -> bool:
        """是否具备给定角色集合中的任一角色。"""
        return any(code in role_codes for code in self.role_codes)


@dataclass(frozen=True, slots=True)
class AuthorizationContext:
    """一次 Agent Run 的授权上下文：Run 开始时构造，Run 内所有工具调用复用。

    携带两份用户侧结论（均来自 chat-auth 同步的授权副本的进程内缓存）：
    - ``permissions``：权限码集合 → 权限码闸（工具要求的 required_permissions
      是否为其子集）；
    - ``subject``：角色原文与部门展开 → 范围闸（工具配置的角色/部门范围是否
      与之相交）。

    ``version`` 是构造时进程缓存里的快照版本，``loaded_at`` 用于 TTL 兜底。
    执行闸每次调用先比对 ``version`` 与缓存当前版本、``loaded_at`` 与最大
    年龄：任一过期即重建。重建后仍不满足就拒绝——撤权最迟在下一次工具
    调用生效，Run 中途不会拿着旧权限继续执行。

    它不是永久有效的授权凭证：所有判定都发生在执行闸内部，过期由闸负责，
    调用方不能绕过闸直接使用。
    """

    tenant_id: str
    user_id: str
    permissions: frozenset[str]
    subject: AuthorizationSnapshotSubject
    version: int
    loaded_at: datetime
