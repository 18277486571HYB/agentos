"""请求级认证上下文：将已验证的 Principal / TenantContext 绑定到当前请求。

规则：
- 上下文一旦建立，在整个请求生命周期内不可变。
- 未建立上下文时调用 get_* 系列方法立即 fail closed（抛出 AuthenticationError）。
- 此模块不依赖任何框架，通过依赖注入或 FastAPI Depends 使用。
"""

from __future__ import annotations

from dataclasses import dataclass

from agentos.security.ports import (
    AuthenticationError,
    PermissionChecker,
    Principal,
    TenantContext,
    TokenVerifier,
)


@dataclass(frozen=True, slots=True)
class AuthContext:
    """单次请求的完整认证上下文，存放到 FastAPI request.state.auth。

    一旦通过 middleware 建立，整个请求链路中只读；
    下游用例从此取 principal / tenant_context，不再重新解析 Token。
    """

    principal: Principal
    tenant_context: TenantContext
    raw_token: str
    """原始 Bearer Token，供需要转发凭证的场景使用（如透传给下游服务）。
    禁止写入日志，禁止序列化到响应体。"""


async def build_auth_context(
    token: str,
    *,
    verifier: TokenVerifier,
) -> AuthContext:
    """验证 token 并构建 AuthContext。

    失败时直接透传 AuthenticationError，由中间件统一处理。
    token 不写入日志。
    """
    principal = await verifier.verify(token)
    tenant_context = TenantContext(
        tenant_id=principal.tenant_id,
        principal=principal,
    )
    return AuthContext(
        principal=principal,
        tenant_context=tenant_context,
        raw_token=token,
    )


def extract_bearer_token(authorization_header: str | None) -> str:
    """从 Authorization 头提取 Bearer Token，格式非法时抛出 AuthenticationError。

    期望格式：Bearer <token>
    """
    if not authorization_header:
        raise AuthenticationError("缺少 Authorization 请求头")
    scheme, _, credential = authorization_header.partition(" ")
    if scheme.lower() != "bearer" or not credential.strip():
        raise AuthenticationError(
            "Authorization 头格式无效，期望格式：Bearer <token>"
        )
    return credential.strip()


class AuthContextDep:
    """FastAPI 依赖项工厂：从 request.state 取出已建立的 AuthContext。

    中间件负责建立并写入 request.state.auth；
    路由层通过此依赖项取出，永远不自行验证 Token。
    """

    @staticmethod
    def require(state_auth: object | None) -> AuthContext:
        """取出 AuthContext；未建立（中间件未运行）时 fail closed。"""
        if not isinstance(state_auth, AuthContext):
            raise AuthenticationError(
                "AuthContext 未建立，请确认认证中间件已正确加载"
            )
        return state_auth

    @staticmethod
    def require_permission(
        auth_context: AuthContext,
        permission_code: str,
    ) -> None:
        """同步检查 principal 的 scopes 是否包含指定权限码（粗粒度快速检查）。

        细粒度权限（平台权限注册表中的 PlatformPermission）需通过
        PermissionChecker.has_permission() 进行异步查询，不在此处处理。
        """
        if permission_code not in auth_context.principal.scopes:
            from agentos.security.ports import AuthorizationError
            raise AuthorizationError(
                f"权限不足：缺少 {permission_code!r}，无法执行此操作"
            )
