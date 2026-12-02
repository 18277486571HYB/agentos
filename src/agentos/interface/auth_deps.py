"""业务路由共用的认证依赖。

此前 sessions / runs / tools / settings / usage / approvals 六个路由文件各自
复制了一份 ``get_principal``，实现细节已经分叉（有的支持租户指定头，有的没有）。
这里收敛成唯一实现：行为差异会直接变成鉴权漏洞，不能靠各文件自觉保持一致。

规则：
- 缺少或非法 Bearer Token → 401（AuthenticationError）。
- 入口限流按已验证租户执行。
- 租户被暂停/删除 → 403。
- 平台管理员可携带 ``X-AgentOS-Tenant`` 切换数据作用域；普通租户携带一律 403。
- 认证通过后把租户写入 contextvar，本请求内所有 UoW 事务自动注入 ``app.tenant_id``。
"""

from __future__ import annotations

from typing import Annotated, cast

from fastapi import Depends, Request

from agentos.security.ports import AuthenticationError, AuthorizationError, Principal


async def get_principal(request: Request) -> Principal:
    """验证 Bearer Token 并绑定本请求的租户作用域。"""
    from agentos.bootstrap.rate_limit_runtime import get_rate_limiter
    from agentos.infrastructure.postgres.tenant_context import bind_tenant
    from agentos.infrastructure.throttling.dependency import enforce
    from agentos.interface.platform_auth import (
        TENANT_HEADER,
        ensure_tenant_active,
        is_platform_admin,
    )

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    verifier = request.app.state.container.token_verifier
    principal = cast(Principal, await verifier.verify(auth_header[len("Bearer ") :]))

    enforce(principal, get_rate_limiter())

    header_tenant = (request.headers.get(TENANT_HEADER) or "").strip()
    if header_tenant:
        if not is_platform_admin(principal):
            raise AuthorizationError("仅平台管理员可使用租户指定头")
        await ensure_tenant_active(request, header_tenant)
        bind_tenant(header_tenant)
        return principal

    await ensure_tenant_active(request, principal.tenant_id)
    bind_tenant(principal.tenant_id)
    return principal


PrincipalDep = Annotated[Principal, Depends(get_principal)]


def bound_tenant_id(principal: Principal) -> str:
    """本请求生效的租户：已 bind_tenant 时取绑定值，否则回落令牌租户。"""
    from agentos.infrastructure.postgres.tenant_context import current_tenant_id

    return current_tenant_id() or principal.tenant_id
