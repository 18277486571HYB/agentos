"""TenantManager：租户生命周期管理应用服务。

规则：
- 只依赖 domain 层实体和 UnitOfWork Port；不直接访问数据库。
- 租户删除不是物理删除，而是状态迁移到 DELETED，数据保留供审计。
- 跨租户隔离：TenantManager 自身的操作只能由平台管理员调用，不开放给普通用户。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tenant import Tenant, TenantStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class TenantProvisionerPort(Protocol):
    """租户库供给端口：建库并初始化，返回该库 DSN。"""

    async def provision(self, tenant_id: str) -> str: ...


class TenantManager:
    """租户创建、状态变更和数据导出的应用服务。

    数据导出和永久删除功能留待步骤九后续集成，当前实现核心生命周期管理。
    多库部署：注入 provisioner 时，create_tenant 会先建好租户专属库并
    初始化 schema，再把 DSN 写入注册表（tenants.dsn）。
    """

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        *,
        provisioner: TenantProvisionerPort | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._provisioner = provisioner

    async def create_tenant(
        self,
        *,
        slug: str,
        name: str,
    ) -> Tenant:
        """创建新租户；slug 全局唯一，冲突时抛出 ConflictError。

        配置了 provisioner 时：先供给专属库（建库 + schema + 基线），
        取得 DSN 后连同租户一起写入注册表；供给失败则中止，不落半成品注册行。
        """
        dsn: str | None = None
        if self._provisioner is not None:
            dsn = await self._provisioner.provision(slug)
        async with self._uow_factory() as uow:
            existing = await uow.tenants.get_by_slug(slug)
            if existing is not None:
                raise ConflictError(f"slug {slug!r} 已被占用，请换一个唯一标识符")
            tenant = Tenant.create(slug=slug, name=name, dsn=dsn)
            await uow.tenants.save(tenant)
            await uow.commit()
        return tenant

    async def get_tenant(self, *, tenant_id: uuid.UUID) -> Tenant:
        """查询租户；不存在时抛出 NotFoundError。"""
        async with self._uow_factory() as uow:
            tenant = await uow.tenants.get_by_id(tenant_id)
        if tenant is None:
            raise NotFoundError("Tenant", str(tenant_id))
        return tenant

    async def list_tenants(self) -> list[Tenant]:
        """列出全部租户（按 created_at 降序），供平台管理控制台使用。

        结果不携带 DSN（持久层列表 SQL 即不检索该列）。
        """
        async with self._uow_factory() as uow:
            return list(await uow.tenants.list_all())

    async def suspend_tenant(self, *, tenant_id: uuid.UUID) -> Tenant:
        """暂停租户（ACTIVE → SUSPENDED）；暂停期间 API 调用均被拒绝。"""
        async with self._uow_factory() as uow:
            tenant = await uow.tenants.get_by_id(tenant_id)
            if tenant is None:
                raise NotFoundError("Tenant", str(tenant_id))
            updated = tenant.with_status(TenantStatus.SUSPENDED)
            await uow.tenants.save(updated)
            await uow.commit()
        return updated

    async def reactivate_tenant(self, *, tenant_id: uuid.UUID) -> Tenant:
        """恢复租户（SUSPENDED → ACTIVE）。"""
        async with self._uow_factory() as uow:
            tenant = await uow.tenants.get_by_id(tenant_id)
            if tenant is None:
                raise NotFoundError("Tenant", str(tenant_id))
            if tenant.status != TenantStatus.SUSPENDED:
                raise ConflictError(
                    f"只有 SUSPENDED 状态的租户可以恢复，当前状态：{tenant.status}"
                )
            updated = tenant.with_status(TenantStatus.ACTIVE)
            await uow.tenants.save(updated)
            await uow.commit()
        return updated

    async def delete_tenant(self, *, tenant_id: uuid.UUID) -> Tenant:
        """软删除租户（→ DELETED）；数据保留用于审计，不可恢复。"""
        async with self._uow_factory() as uow:
            tenant = await uow.tenants.get_by_id(tenant_id)
            if tenant is None:
                raise NotFoundError("Tenant", str(tenant_id))
            updated = tenant.with_status(TenantStatus.DELETED)
            await uow.tenants.save(updated)
            await uow.commit()
        return updated

