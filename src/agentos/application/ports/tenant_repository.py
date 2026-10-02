"""TenantRepository Port：租户持久化的抽象接口。

规则：只依赖 stdlib、Domain 类型和 Application 错误；禁止引入任何 ORM、SQL 或基础设施依赖。
"""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.tenant import Tenant, TenantStatus


@runtime_checkable
class TenantRepository(Protocol):
    """持久化 Tenant 的端口接口。

    所有写操作必须先完成租户归属校验，再执行持久化。
    """

    async def create(self, tenant: Tenant) -> Tenant:
        """持久化一个新 Tenant，slug 冲突时抛出 TenantSlugConflictError。"""
        ...

    async def get_by_id(self, tenant_id: uuid.UUID) -> Tenant | None:
        """按 ID 查询 Tenant；不存在时返回 None。"""
        ...

    async def get_by_slug(self, slug: str) -> Tenant | None:
        """按 slug 查询 Tenant；不存在时返回 None。"""
        ...

    async def update_status(
        self,
        *,
        tenant_id: uuid.UUID,
        status: TenantStatus,
    ) -> Tenant:
        """更新租户状态；不存在时抛出 TenantNotFoundError。"""
        ...


class TenantNotFoundError(Exception):
    """按 ID 或 slug 未找到 Tenant 时抛出。"""

    def __init__(self, identifier: str) -> None:
        super().__init__(f"Tenant 不存在：{identifier}")
        self.identifier = identifier


class TenantSlugConflictError(Exception):
    """创建 Tenant 时 slug 已存在时抛出。"""

    def __init__(self, slug: str) -> None:
        super().__init__(f"Tenant slug 已被占用：{slug}")
        self.slug = slug
