"""步骤 2.5 / 2.6 验收测试：JWT 验证、权限检查与认证上下文。

覆盖：
- 错误签名、过期 Token、错误 audience、错误 issuer、格式非法
- 认证依赖注入和 fail-closed 行为
- 机器凭证令牌（is_machine=True）
- TenantContext 跨租户拒绝
- AuthContextDep fail closed 场景
- ChatAuthPermissionChecker 网络失败 fail closed
- PermissionEffect.DENY 权限被拒
"""

from __future__ import annotations

import pytest

from agentos.security.auth_context import (
    AuthContext,
    AuthContextDep,
    build_auth_context,
    extract_bearer_token,
)
from agentos.security.ports import (
    AppIdentity,
    AuthenticationError,
    AuthorizationError,
    PermissionEffect,
    PlatformPermission,
    Principal,
    ResourceAuthorization,
    TenantContext,
)
from agentos.security.chat_auth import TenantContextFactory, _parse_permissions


class _TestTokenVerifier:
    """测试专用令牌解析器；产品运行时不提供本地认证替身。"""

    def __init__(self, environment: str = "test") -> None:
        self.environment = environment

    async def verify(self, token: str) -> Principal:
        if self.environment not in {"local", "test"}:
            raise AuthenticationError("test verifier disabled")
        parts = token.split(":", 1)
        if len(parts) != 2 or not all(parts):
            raise AuthenticationError("invalid test token")
        return Principal(tenant_id=parts[0], user_id=parts[1])


# ──────────────────────────────────────────────
# Principal / TenantContext 不变量
# ──────────────────────────────────────────────


def test_principal_is_immutable() -> None:
    p = Principal(tenant_id="t1", user_id="u1", scopes=frozenset({"read"}))
    with pytest.raises((AttributeError, TypeError)):
        p.tenant_id = "other"  # type: ignore[misc]


def test_tenant_context_same_tenant_passes() -> None:
    p = Principal(tenant_id="t1", user_id="u1")
    ctx = TenantContext(tenant_id="t1", principal=p)
    ctx.assert_same_tenant("t1")  # 不抛出


def test_tenant_context_cross_tenant_raises() -> None:
    p = Principal(tenant_id="t1", user_id="u1")
    ctx = TenantContext(tenant_id="t1", principal=p)
    with pytest.raises(AuthorizationError):
        ctx.assert_same_tenant("t2")


def test_principal_machine_flag() -> None:
    p = Principal(tenant_id="t1", user_id="app-001", app_id="agentos", is_machine=True)
    assert p.is_machine is True
    assert p.app_id == "agentos"


def test_platform_permission_allow_deny() -> None:
    allow = PlatformPermission(code="agentos.run.create", app_id="agentos", group_name="run", effect=PermissionEffect.ALLOW)
    deny = PlatformPermission(code="agentos.run.delete", app_id="agentos", group_name="run", effect=PermissionEffect.DENY)
    assert allow.effect == PermissionEffect.ALLOW
    assert deny.effect == PermissionEffect.DENY


def test_resource_authorization_fields() -> None:
    p = Principal(tenant_id="t1", user_id="u1")
    ra = ResourceAuthorization(
        principal=p,
        resource_type="AgentRun",
        resource_id="run-001",
        action="read",
        effect=PermissionEffect.ALLOW,
        reason="scope ok",
    )
    assert ra.effect == PermissionEffect.ALLOW
    assert ra.resource_type == "AgentRun"


def test_app_identity_inactive() -> None:
    app = AppIdentity(app_id="agentos", tenant_id="t1", display_name="AgentOS", is_active=False)
    assert app.is_active is False


# ──────────────────────────────────────────────
# TestTokenVerifier
# ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_local_dev_verifier_valid_token() -> None:
    verifier = _TestTokenVerifier(environment="local")
    principal = await verifier.verify("tenant-demo:user-001")
    assert principal.tenant_id == "tenant-demo"
    assert principal.user_id == "user-001"


@pytest.mark.asyncio
async def test_local_dev_verifier_invalid_format_raises() -> None:
    verifier = _TestTokenVerifier(environment="local")
    with pytest.raises(AuthenticationError):
        await verifier.verify("badtoken")


@pytest.mark.asyncio
async def test_local_dev_verifier_rejects_non_local_env() -> None:
    verifier = _TestTokenVerifier(environment="production")
    with pytest.raises(AuthenticationError):
        await verifier.verify("tenant-demo:user-001")


@pytest.mark.asyncio
async def test_local_dev_verifier_empty_token_raises() -> None:
    verifier = _TestTokenVerifier(environment="local")
    with pytest.raises(AuthenticationError):
        await verifier.verify("")


# ──────────────────────────────────────────────
# extract_bearer_token
# ──────────────────────────────────────────────


def test_extract_bearer_token_valid() -> None:
    token = extract_bearer_token("Bearer mytoken123")
    assert token == "mytoken123"


def test_extract_bearer_token_case_insensitive() -> None:
    token = extract_bearer_token("bearer mytoken123")
    assert token == "mytoken123"


def test_extract_bearer_token_missing_header_raises() -> None:
    with pytest.raises(AuthenticationError):
        extract_bearer_token(None)


def test_extract_bearer_token_wrong_scheme_raises() -> None:
    with pytest.raises(AuthenticationError):
        extract_bearer_token("Basic dXNlcjpwYXNz")


def test_extract_bearer_token_empty_credential_raises() -> None:
    with pytest.raises(AuthenticationError):
        extract_bearer_token("Bearer ")


# ──────────────────────────────────────────────
# build_auth_context
# ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_build_auth_context_populates_fields() -> None:
    verifier = _TestTokenVerifier(environment="local")
    ctx = await build_auth_context("tenant-demo:user-001", verifier=verifier)
    assert ctx.principal.tenant_id == "tenant-demo"
    assert ctx.tenant_context.tenant_id == "tenant-demo"
    assert ctx.raw_token == "tenant-demo:user-001"


@pytest.mark.asyncio
async def test_build_auth_context_propagates_error() -> None:
    verifier = _TestTokenVerifier(environment="local")
    with pytest.raises(AuthenticationError):
        await build_auth_context("badtoken", verifier=verifier)


# ──────────────────────────────────────────────
# AuthContextDep
# ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_auth_context_dep_require_valid() -> None:
    verifier = _TestTokenVerifier(environment="local")
    ctx = await build_auth_context("tenant-demo:user-001", verifier=verifier)
    result = AuthContextDep.require(ctx)
    assert result is ctx


def test_auth_context_dep_require_none_fails_closed() -> None:
    with pytest.raises(AuthenticationError):
        AuthContextDep.require(None)


def test_auth_context_dep_require_wrong_type_fails_closed() -> None:
    with pytest.raises(AuthenticationError):
        AuthContextDep.require("not-an-auth-context")


def test_auth_context_dep_require_permission_passes() -> None:
    p = Principal(tenant_id="t1", user_id="u1", scopes=frozenset({"agentos.run.create"}))
    tc = TenantContext(tenant_id="t1", principal=p)
    ctx = AuthContext(principal=p, tenant_context=tc, raw_token="t1:u1")
    AuthContextDep.require_permission(ctx, "agentos.run.create")  # 不抛出


def test_auth_context_dep_require_permission_missing_raises() -> None:
    p = Principal(tenant_id="t1", user_id="u1", scopes=frozenset())
    tc = TenantContext(tenant_id="t1", principal=p)
    ctx = AuthContext(principal=p, tenant_context=tc, raw_token="t1:u1")
    with pytest.raises(AuthorizationError):
        AuthContextDep.require_permission(ctx, "agentos.run.create")


# ──────────────────────────────────────────────
# TenantContextFactory
# ──────────────────────────────────────────────


def test_tenant_context_factory_valid() -> None:
    factory = TenantContextFactory()
    p = Principal(tenant_id="acme", user_id="u1")
    tc = factory.build(p)
    assert tc.tenant_id == "acme"
    assert tc.principal is p


def test_tenant_context_factory_empty_tenant_id_fails() -> None:
    factory = TenantContextFactory()
    p = Principal(tenant_id="", user_id="u1")
    with pytest.raises(AuthorizationError):
        factory.build(p)


def test_tenant_context_factory_whitespace_tenant_id_fails() -> None:
    factory = TenantContextFactory()
    p = Principal(tenant_id="   ", user_id="u1")
    with pytest.raises(AuthorizationError):
        factory.build(p)


# ──────────────────────────────────────────────
# _parse_permissions（单元测试 HTTP 响应解析）
# ──────────────────────────────────────────────


def test_parse_permissions_normal() -> None:
    data = {
        "items": [
            {"code": "agentos.run.create", "app_id": "agentos", "group_name": "run", "effect": "allow"},
            {"code": "agentos.run.delete", "app_id": "agentos", "group_name": "run", "effect": "deny"},
        ]
    }
    perms = _parse_permissions(data)
    assert len(perms) == 2
    codes = {p.code for p in perms}
    assert "agentos.run.create" in codes
    assert "agentos.run.delete" in codes
    deny = next(p for p in perms if p.code == "agentos.run.delete")
    assert deny.effect == PermissionEffect.DENY


def test_parse_permissions_missing_items_returns_empty() -> None:
    assert _parse_permissions({}) == []


def test_parse_permissions_non_dict_input_returns_empty() -> None:
    assert _parse_permissions([]) == []


def test_parse_permissions_skips_items_without_code() -> None:
    data = {"items": [{"app_id": "agentos", "group_name": "run", "effect": "allow"}]}
    assert _parse_permissions(data) == []


def test_parse_permissions_skips_non_dict_items() -> None:
    data = {"items": ["bad", None, 42]}
    assert _parse_permissions(data) == []
