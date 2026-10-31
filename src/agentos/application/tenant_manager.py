"""TenantManager：租户生命周期管理应用服务。

规则：
- 只依赖 domain 层实体和 UnitOfWork Port；不直接访问数据库。
- 软删除（delete_tenant）只把状态迁到 DELETED、数据保留；永久删除
  （purge_tenant）才删库与注册行，且必须先软删除 + 人工确认。
- 跨租户隔离：TenantManager 自身的操作只能由平台管理员调用，不开放给普通用户。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tenant import Tenant, TenantStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)


class TenantProvisionerPort(Protocol):
    """租户库供给端口：建库并初始化，返回该库 DSN。"""

    async def provision(self, tenant_id: str) -> str: ...

    async def drop_database(self, tenant_id: str) -> bool: ...


class TenantExportPort(Protocol):
    """租户数据导出端口：返回可序列化的导出结构。"""

    async def read(self, tenant_id: str) -> dict[str, Any]: ...


class TenantBootstrapPort(Protocol):
    """租户库内置数据引导端口：幂等预装平台内置插件/工具。"""

    async def bootstrap(self, tenant_id: str) -> None: ...


class TenantStatusGuardPort(Protocol):
    """租户状态守卫的失效接口：状态变更后立即让缓存失效。"""

    def invalidate(self, tenant_id: str) -> None: ...


class TenantManager:
    """租户创建、状态变更、数据导出与永久删除。

    多库部署：注入 provisioner 时，create_tenant 会先建好租户专属库并
    初始化 schema，再把 DSN 写入注册表（tenants.dsn）。

    永久删除是两步操作，不可跳步：先 ``delete_tenant``（软删除，数据保留），
    再 ``purge_tenant``（删库 + 删注册行）。中间隔着一次人工确认，避免
    一次误调用就丢掉整个租户的数据。
    """

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        *,
        provisioner: TenantProvisionerPort | None = None,
        bootstrapper: TenantBootstrapPort | None = None,
        status_guard: TenantStatusGuardPort | None = None,
        exporter: TenantExportPort | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._provisioner = provisioner
        self._bootstrapper = bootstrapper
        self._status_guard = status_guard
        self._exporter = exporter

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
                raise ConflictError(f"只有 SUSPENDED 状态的租户可以恢复，当前状态：{tenant.status}")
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

    async def export_tenant(self, *, tenant_id: uuid.UUID) -> dict[str, Any]:
        """导出该租户的业务数据（只读）。

        多库部署下数据在租户库；单库部署下同一份数据在主库，pool 路由会自动回落。
        """
        tenant = await self.get_tenant(tenant_id=tenant_id)
        if self._exporter is None:
            raise ConflictError("未配置租户数据导出能力（缺少租户库路由）")
        data = await self._exporter.read(tenant.slug)
        data["tenant"] = {
            "id": str(tenant.id),
            "slug": tenant.slug,
            "name": tenant.name,
            "status": tenant.status.value,
            "created_at": tenant.created_at.isoformat(),
        }
        data["generated_at"] = datetime.now(UTC).isoformat()
        return data

    async def purge_tenant(self, *, tenant_id: uuid.UUID, confirm_slug: str) -> dict[str, Any]:
        """永久删除：删租户库 + 删注册行。不可恢复。

        三重前置条件缺一不可：租户必须已软删除（deleted）、``confirm_slug``
        必须与租户 slug 完全一致、配置了 provisioner 才能删库（否则只删注册行，
        并在结果里明确说明库仍存在）。
        """
        tenant = await self.get_tenant(tenant_id=tenant_id)
        if tenant.status != TenantStatus.DELETED:
            raise ConflictError(
                "永久删除前必须先软删除租户（DELETE /v1/tenants/{id}），"
                f"当前状态：{tenant.status}"
            )
        if confirm_slug != tenant.slug:
            raise ConflictError("确认串与租户 slug 不一致，已拒绝永久删除")

        database_dropped = False
        if self._provisioner is not None:
            database_dropped = await self._provisioner.drop_database(tenant.slug)

        async with self._uow_factory() as uow:
            await uow.tenants.delete(tenant.id)
            await uow.commit()
        self._invalidate(tenant.slug)
        LOGGER.warning(
            "租户已永久删除",
            extra={
                "tenant_id": str(tenant.id),
                "slug": tenant.slug,
                "db_dropped": database_dropped,
            },
        )
        return {
            "tenant_id": str(tenant.id),
            "slug": tenant.slug,
            "database_dropped": database_dropped,
            "registry_row_deleted": True,
        }
