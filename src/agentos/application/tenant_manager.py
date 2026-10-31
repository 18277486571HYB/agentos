"""TenantManager：租户生命周期管理应用服务。

规则：
- 只依赖 domain 层实体和 UnitOfWork Port；不直接访问数据库。
- 租户删除不是物理删除，而是状态迁移到 DELETED，数据保留供审计。
- 跨租户隔离：TenantManager 自身的操作只能由平台管理员调用，不开放给普通用户。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tenant import Tenant, TenantStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)


class TenantProvisionerPort(Protocol):
    """租户库供给端口：建库并初始化，返回该库 DSN。"""

    async def provision(self, tenant_id: str) -> str: ...


class TenantBootstrapPort(Protocol):
    """租户库内置数据引导端口：幂等预装平台内置插件/工具。"""

    async def bootstrap(self, tenant_id: str) -> None: ...


class TenantStatusGuardPort(Protocol):
    """租户状态守卫的失效接口：状态变更后立即让缓存失效。"""

    def invalidate(self, tenant_id: str) -> None: ...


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
        bootstrapper: TenantBootstrapPort | None = None,
        status_guard: TenantStatusGuardPort | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._provisioner = provisioner
        self._bootstrapper = bootstrapper
        self._status_guard = status_guard

    async def create_tenant(
        self,
        *,
        slug: str,
        name: str,
    ) -> Tenant:
        """创建新租户；slug 全局唯一，冲突时抛出 ConflictError。

        配置了 provisioner 时：先供给专属库（建库 + schema + 基线），
        取得 DSN 后连同租户一起写入注册表；供给失败则中止，不落半成品注册行。
        配置了 bootstrapper 时：注册完成后立即向该租户库预装内置插件/工具，
        保证不重启 worker 也能使用文档类工具。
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
        if self._bootstrapper is not None and dsn is not None:
            # 注册行已落库；内置数据引导失败不应回滚租户创建（租户本身可用），
            # 但必须让运维可见——worker 下次启动会兜底重试。
            try:
                await self._bootstrapper.bootstrap(slug)
            except Exception:
                LOGGER.exception("新租户库内置数据引导失败，待 worker 启动时补齐：%s", slug)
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
        """暂停租户（ACTIVE → SUSPENDED）；暂停期间业务接口拒绝访问。"""
        async with self._uow_factory() as uow:
            tenant = await uow.tenants.get_by_id(tenant_id)
            if tenant is None:
                raise NotFoundError("Tenant", str(tenant_id))
            updated = tenant.with_status(TenantStatus.SUSPENDED)
            await uow.tenants.save(updated)
            await uow.commit()
        self._invalidate(updated.slug)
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
        self._invalidate(updated.slug)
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
        self._invalidate(updated.slug)
        return updated

    def _invalidate(self, slug: str) -> None:
        """状态变更后让入口守卫的缓存立即失效，不必等 TTL 过期。"""
        if self._status_guard is not None:
            self._status_guard.invalidate(slug)

