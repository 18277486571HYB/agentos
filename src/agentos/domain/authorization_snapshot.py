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
