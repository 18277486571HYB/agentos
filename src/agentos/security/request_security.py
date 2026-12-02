"""AgentOS 默认请求安全策略。

这里不依赖 FastAPI、数据库或任何外部身份平台；外部认证系统只负责通过
CredentialVerifier 生成 Principal，AgentOS 再根据显式策略解析租户作用域。
"""

from __future__ import annotations

from agentos.security.ports import (
    AuthorizationError,
    Principal,
    TenantScope,
    TenantScopePolicy,
    TenantScopeResolver,
    TenantScopeSource,
)

PLATFORM_MANAGE_SCOPE = "agentos.platform.manage"
OBSERVABILITY_READ_SCOPE = "agentos.observability.read"
PLATFORM_TENANT_ID = "__platform__"


def is_platform_principal(
    principal: Principal,
    *,
    platform_scope: str = PLATFORM_MANAGE_SCOPE,
    platform_tenant_id: str = PLATFORM_TENANT_ID,
) -> bool:
    """判断 Principal 是否具备 AgentOS 跨租户管理能力。"""
    return platform_scope in principal.scopes or principal.tenant_id == platform_tenant_id


class DefaultTenantScopeResolver:
    """统一处理自租户、跨租户和平台默认作用域。"""

    def __init__(
        self,
        *,
        platform_scope: str = PLATFORM_MANAGE_SCOPE,
        platform_tenant_id: str = PLATFORM_TENANT_ID,
    ) -> None:
        self._platform_scope = platform_scope
        self._platform_tenant_id = platform_tenant_id

    async def resolve(
        self,
        *,
        principal: Principal,
        requested_tenant_id: str | None,
        policy: TenantScopePolicy,
    ) -> TenantScope:
        requested = (requested_tenant_id or "").strip() or None
        is_platform = is_platform_principal(
            principal,
            platform_scope=self._platform_scope,
            platform_tenant_id=self._platform_tenant_id,
        )

        if policy == TenantScopePolicy.SELF_ONLY:
            if requested is not None:
                raise AuthorizationError("当前凭证只能访问自身租户")
            return TenantScope(
                tenant_id=principal.tenant_id,
                source=TenantScopeSource.PRINCIPAL,
            )

        if policy == TenantScopePolicy.TARGET_REQUIRED:
            if not is_platform:
                raise AuthorizationError("仅具备 AgentOS 跨租户授权的主体可访问该资源")
            if requested is None:
                raise ValueError("必须指定目标租户")
            return TenantScope(
                tenant_id=requested,
                source=TenantScopeSource.DELEGATED,
                cross_tenant=requested != principal.tenant_id,
            )

        if policy == TenantScopePolicy.TARGET_OPTIONAL:
            if requested is None:
                return TenantScope(
                    tenant_id=principal.tenant_id,
                    source=TenantScopeSource.PRINCIPAL,
                )
            if not is_platform:
                raise AuthorizationError("仅具备 AgentOS 跨租户授权的主体可切换租户")
            return TenantScope(
                tenant_id=requested,
                source=TenantScopeSource.DELEGATED,
                cross_tenant=requested != principal.tenant_id,
            )

        if policy == TenantScopePolicy.PLATFORM_DEFAULT:
            if not is_platform:
                raise AuthorizationError("仅平台管理主体可访问平台作用域")
            if requested is None:
                requested = self._platform_tenant_id
                source = TenantScopeSource.PLATFORM_DEFAULT
            else:
                source = TenantScopeSource.DELEGATED
            return TenantScope(
                tenant_id=requested,
                source=source,
                cross_tenant=requested != principal.tenant_id,
            )

        raise ValueError(f"未知租户作用域策略：{policy}")

    def _is_platform(self, principal: Principal) -> bool:
        return is_platform_principal(
            principal,
            platform_scope=self._platform_scope,
            platform_tenant_id=self._platform_tenant_id,
        )


class ScopeAuthorizationService:
    """不依赖外部权限服务的最小 scope 授权适配器。"""

    def __init__(self, *, required_external_scopes: dict[str, str] | None = None) -> None:
        self._required_external_scopes = dict(required_external_scopes or {})

    async def authorize(
        self,
        *,
        principal: Principal,
        tenant_scope: TenantScope,
        action: str,
        resource_type: str,
        resource_id: str | None = None,
    ) -> None:
        del tenant_scope, resource_type, resource_id
        required = self._required_external_scopes.get(action)
        if required is not None and required not in principal.scopes:
            raise AuthorizationError("权限不足")


TenantScopeResolverPort = TenantScopeResolver


def observability_authorization_service() -> ScopeAuthorizationService:
    """构造默认可观测性授权策略，便于 MCP/外部适配器复用。"""
    return ScopeAuthorizationService(
        required_external_scopes={"observability.read": OBSERVABILITY_READ_SCOPE}
    )
