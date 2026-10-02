"""security 包：身份验证、授权决策、租户上下文与策略边界。

对外暴露最小必要接口；其余内部类型通过子模块直接导入。
"""

from agentos.security.auth_context import AuthContext, AuthContextDep, build_auth_context, extract_bearer_token
from agentos.security.chat_auth import ChatAuthPermissionChecker, TenantContextFactory
from agentos.security.jwt_verifier import JwtVerifier
from agentos.security.ports import (
    AppIdentity,
    AuthenticationError,
    AuthorizationError,
    PermissionChecker,
    PermissionEffect,
    PlatformPermission,
    Principal,
    ResourceAuthorization,
    TenantContext,
    TokenVerifier,
)
from agentos.security.resource_authorization import ResourceAuthorizationService
from agentos.security.stub import LocalDevTokenVerifier

__all__ = [
    # 端口类型
    "Principal",
    "TenantContext",
    "AppIdentity",
    "PlatformPermission",
    "PermissionEffect",
    "ResourceAuthorization",
    "TokenVerifier",
    "PermissionChecker",
    "AuthenticationError",
    "AuthorizationError",
    # 请求上下文
    "AuthContext",
    "AuthContextDep",
    "build_auth_context",
    "extract_bearer_token",
    # 生产实现
    "JwtVerifier",
    "ChatAuthPermissionChecker",
    "TenantContextFactory",
    "ResourceAuthorizationService",
    # 开发 Stub
    "LocalDevTokenVerifier",
]
