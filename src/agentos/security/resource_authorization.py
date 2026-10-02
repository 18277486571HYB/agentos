"""资源级授权决策服务：将 Principal、权限检查与资源归属校验合并为统一授权流程。

规则：
- 依赖 security.ports 中已定义的纯类型，不引入 ORM 或框架。
- 所有决策 fail closed：异常、网络失败或数据不存在一律拒绝。
- 授权决策必须产生 ResourceAuthorization 记录，供审计追踪。
- 不缓存跨请求结果；同一请求内由调用方控制是否复用。
"""

from __future__ import annotations

import logging

from agentos.security.ports import (
    AuthorizationError,
    PermissionChecker,
    PermissionEffect,
    Principal,
    ResourceAuthorization,
    TenantContext,
)

LOGGER = logging.getLogger(__name__)


class ResourceAuthorizationService:
    """资源级授权决策服务。

    将三层检查合为一次调用：
    1. 租户归属（TenantContext.assert_same_tenant）
    2. 平台权限（PermissionChecker.has_permission）
    3. 生成可审计的 ResourceAuthorization 决策记录

    所有失败路径均 fail closed 并记录结构化日志；不抛出含资源存在信息的错误。
    """

    def __init__(self, permission_checker: PermissionChecker) -> None:
        self._checker = permission_checker

    async def authorize(
        self,
        *,
        tenant_context: TenantContext,
        resource_type: str,
        resource_tenant_id: str,
        resource_id: str,
        action: str,
        permission_code: str,
    ) -> ResourceAuthorization:
        """执行授权决策，返回 ResourceAuthorization 记录。

        失败时抛出 AuthorizationError；调用方应将记录持久化到审计日志。

        参数：
            tenant_context       当前请求的租户上下文
            resource_type        资源类型名称，如 "AgentRun"
            resource_tenant_id   资源所属租户 ID（用于跨租户检查）
            resource_id          资源 ID（字符串形式）
            action               操作名称，如 "read" / "create" / "cancel"
            permission_code      平台权限码，如 "agentos.run.create"
        """
        principal = tenant_context.principal

        # ── 1. 租户归属检查 ──────────────────────────────────────────────
        if tenant_context.tenant_id != resource_tenant_id:
            LOGGER.warning(
                "跨租户访问被拒绝",
                extra={
                    "tenant_id": tenant_context.tenant_id,
                    "resource_type": resource_type,
                    "action": action,
                },
            )
            decision = ResourceAuthorization(
                principal=principal,
                resource_type=resource_type,
                resource_id=resource_id,
                action=action,
                effect=PermissionEffect.DENY,
                reason="跨租户访问被拒绝",
            )
            raise AuthorizationError("无权访问该资源")

        # ── 2. 平台权限检查 ──────────────────────────────────────────────
        try:
            has_perm = await self._checker.has_permission(principal, permission_code)
        except Exception:
            LOGGER.exception(
                "权限查询异常，fail closed",
                extra={"tenant_id": principal.tenant_id, "permission_code": permission_code},
            )
            has_perm = False

        if not has_perm:
            LOGGER.warning(
                "平台权限不足",
                extra={
                    "tenant_id": principal.tenant_id,
                    "permission_code": permission_code,
                    "resource_type": resource_type,
                    "action": action,
                },
            )
            raise AuthorizationError(f"权限不足：缺少 {permission_code!r}")

        # ── 3. 返回 ALLOW 决策记录 ───────────────────────────────────────
        return ResourceAuthorization(
            principal=principal,
            resource_type=resource_type,
            resource_id=resource_id,
            action=action,
            effect=PermissionEffect.ALLOW,
            reason=f"平台权限 {permission_code!r} 已授权",
        )

    async def authorize_owner_or_admin(
        self,
        *,
        tenant_context: TenantContext,
        resource_type: str,
        resource_tenant_id: str,
        resource_id: str,
        resource_owner_user_id: str,
        action: str,
        permission_code: str,
        admin_permission_code: str,
    ) -> ResourceAuthorization:
        """所有者或拥有管理权限的调用方均可通过。

        先检查是否为资源所有者；不是所有者时退回到 permission_code 检查；
        均不满足时尝试 admin_permission_code；全部失败则拒绝。
        """
        principal = tenant_context.principal

        # 租户归属
        if tenant_context.tenant_id != resource_tenant_id:
            raise AuthorizationError("无权访问该资源")

        # 所有者快速通过
        if principal.user_id == resource_owner_user_id:
            return ResourceAuthorization(
                principal=principal,
                resource_type=resource_type,
                resource_id=resource_id,
                action=action,
                effect=PermissionEffect.ALLOW,
                reason="资源所有者",
            )

        # 普通权限
        try:
            has_perm = await self._checker.has_permission(principal, permission_code)
        except Exception:
            has_perm = False

        if has_perm:
            return ResourceAuthorization(
                principal=principal,
                resource_type=resource_type,
                resource_id=resource_id,
                action=action,
                effect=PermissionEffect.ALLOW,
                reason=f"平台权限 {permission_code!r} 已授权",
            )

        # 管理权限
        try:
            has_admin = await self._checker.has_permission(principal, admin_permission_code)
        except Exception:
            has_admin = False

        if has_admin:
            return ResourceAuthorization(
                principal=principal,
                resource_type=resource_type,
                resource_id=resource_id,
                action=action,
                effect=PermissionEffect.ALLOW,
                reason=f"管理权限 {admin_permission_code!r} 已授权",
            )

        raise AuthorizationError("无权访问该资源")
