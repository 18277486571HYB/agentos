"""HTTP 入口共享安全依赖。

新代码应从这里取得 Principal / RequestSecurityContext；旧路由可以继续调用
platform_auth 的兼容 façade，逐步迁移而不改变现有错误语义。
"""

from __future__ import annotations

from typing import Annotated, cast

from fastapi import Depends, Request

from agentos.infrastructure.postgres.tenant_context import bind_tenant
from agentos.interface.platform_auth import (
    TENANT_HEADER,
    ensure_tenant_active,
    is_platform_admin,
)
from agentos.security.auth_context import extract_bearer_token
from agentos.security.ports import (
    AuthenticationError,
    AuthorizationError,
    Principal,
    RequestSecurityContext,
    TenantScopePolicy,
)
from agentos.security.request_security import DefaultTenantScopeResolver


def _resolver(request: Request) -> DefaultTenantScopeResolver:
    resolver = getattr(request.app.state.container, "tenant_scope_resolver", None)
    if resolver is None:
        resolver = DefaultTenantScopeResolver()
    return cast(DefaultTenantScopeResolver, resolver)


async def get_security_context(
    request: Request,
    *,
    policy: TenantScopePolicy = TenantScopePolicy.SELF_ONLY,
) -> RequestSecurityContext:
    """验证凭证并生成唯一最终租户作用域。"""
    token = extract_bearer_token(request.headers.get("Authorization"))
    verifier = request.app.state.container.token_verifier
    if verifier is None:
        raise AuthenticationError("认证服务尚未就绪")
    principal = await verifier.verify(token)
    requested_tenant = request.headers.get(TENANT_HEADER)
    scope = await _resolver(request).resolve(
        principal=principal,
        requested_tenant_id=requested_tenant,
        policy=policy,
    )
    if policy != TenantScopePolicy.TARGET_REQUIRED:
        await ensure_tenant_active(request, scope.tenant_id)
    bind_tenant(scope.tenant_id)
    context = RequestSecurityContext(
        principal=principal,
        tenant_scope=scope,
        request_id=getattr(request.state, "request_id", None),
        channel="http",
    )
    request.state.security_context = context
    return context


async def get_principal(request: Request) -> Principal:
    """兼容依赖：由统一 SecurityContext 返回 Principal。"""
    return (await get_security_context(request)).principal


PrincipalDep = Annotated[Principal, Depends(get_principal)]


async def require_platform_context(request: Request) -> RequestSecurityContext:
    """兼容平台管理入口：主体必须有平台管理授权。"""
    context = await get_security_context(
        request,
        policy=TenantScopePolicy.TARGET_OPTIONAL,
    )
    if not is_platform_admin(context.principal):
        raise AuthorizationError("仅平台管理员可访问平台管理接口")
    return context
