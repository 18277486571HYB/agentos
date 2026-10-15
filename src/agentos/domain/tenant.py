"""Tenant 领域实体：平台多租户的顶层隔离单元。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - id 在整个生命周期内不变。
  - 进入 DELETED 终态后不再迁移。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum


class TenantStatus(StrEnum):
    """租户生命周期状态。"""

    ACTIVE = "active"
    SUSPENDED = "suspended"  # 暂停，可恢复
    DELETED = "deleted"      # 软删除终态，不可恢复


_TERMINAL_TENANT_STATUSES: frozenset[TenantStatus] = frozenset({TenantStatus.DELETED})


@dataclass(frozen=True, slots=True)
class Tenant:
    """平台租户实体，是所有核心资源的归属根。

    不变量：
    - id 全局唯一，创建后不变。
    - slug 是 URL 安全的短标识符，创建后不变（变更需迁移）。
    - 进入 DELETED 后不允许状态流转。
    """

    id: uuid.UUID
    slug: str           # URL 安全的唯一短标识，如 "acme-corp"
    name: str           # 显示名称
    status: TenantStatus
    created_at: datetime
    updated_at: datetime
    dsn: str | None = None
    """租户专属库 DSN；None 表示使用环境变量模板（共享/单库模式）。"""

    @classmethod
    def create(
        cls,
        *,
        slug: str,
        name: str,
        dsn: str | None = None,
    ) -> Tenant:
        """工厂方法：创建 ACTIVE 状态的新租户。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            slug=slug,
            name=name,
            status=TenantStatus.ACTIVE,
            created_at=now,
            updated_at=now,
            dsn=dsn,
        )

    def with_status(self, status: TenantStatus) -> Tenant:
        """返回更新了状态的新不可变实体。

        进入 DELETED 终态后再次调用时抛出 TenantAlreadyDeletedError。
        """
        if self.status == TenantStatus.DELETED:
            raise TenantAlreadyDeletedError(
                f"租户 {self.id}（{self.slug}）已处于 DELETED 终态，不可再次迁移"
            )
        return Tenant(
            id=self.id,
            slug=self.slug,
            name=self.name,
            status=status,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
            dsn=self.dsn,
        )

    @property
    def is_active(self) -> bool:
        """租户是否处于活跃状态，可创建资源。"""
        return self.status == TenantStatus.ACTIVE

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态（DELETED）。"""
        return self.status in _TERMINAL_TENANT_STATUSES


class TenantAlreadyDeletedError(Exception):
    """租户已处于 DELETED 终态，再次流转时抛出。"""
