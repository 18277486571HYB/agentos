"""平台管理域的认证与租户定位依赖。

约定（0.11.0）：
- 平台管理员判定：Principal.scopes 含 `agentos.platform.manage`，或
  Principal.tenant_id 为平台哨兵租户 `__platform__`。后者是当前签发体系
  （JWT scopes 缺省为空集）下的兜底约定：平台控制台进程令牌以
  `__platform__` 租户身份签发即视为平台管理员。两条件满足其一即可，
  后续令牌统一携带 scope 后哨兵判定自然退役。
- 租户指定头 `X-AgentOS-Tenant: <slug>`：仅对平台管理员生效，把请求的
  数据作用域切换到该租户（覆盖 principal.tenant_id 的绑定）；非平台
  管理员携带此头一律 403——防止普通租户令牌冒用他租户身份。
- 需要租户上下文的 admin 端点（运行监控/事件查询/设置覆盖）：平台
  管理员必须携带该头，缺失返回 400 VALIDATION_ERROR。
"""

from __future__ import annotations

from typing import cast

from fastapi import Request
from fastapi.responses import JSONResponse

from agentos.interface.dto import ErrorResponse
from agentos.security.ports import AuthenticationError, AuthorizationError, Principal

# 平台管理 scope：授予租户生命周期管理、跨租户监控与设置覆盖的权限。
PLATFORM_MANAGE_SCOPE = "agentos.platform.manage"
# 租户自助可观测性 scope：持有该 scope 的租户机器令牌可读取「自己租户」的
# 运行监控数据（MCP /v1/mcp），不能跨租户，也不需要 X-AgentOS-Tenant 头。
OBSERVABILITY_READ_SCOPE = "agentos.observability.read"
# 平台哨兵租户（见 tenant_pool_manager._PLATFORM_TENANT_ID 的语义说明）。
PLATFORM_TENANT_ID = "__platform__"
# 管理面指定目标租户的请求头。
TENANT_HEADER = "X-AgentOS-Tenant"


def is_platform_admin(principal: Principal) -> bool:
    """平台管理员判定：scope 授权或平台哨兵租户身份，二者其一即可。"""
    return (
        PLATFORM_MANAGE_SCOPE in principal.scopes
        or principal.tenant_id == PLATFORM_TENANT_ID
    )


async def verify_bearer(request: Request) -> Principal:
    """验证 Bearer Token，返回 Principal；入口限流按已验证租户执行。"""
    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    verifier = request.app.state.container.token_verifier
    principal = cast(Principal, await verifier.verify(auth_header[len("Bearer ") :]))
    # 入口限流：与业务路由一致的按租户令牌桶。
    from agentos.bootstrap.rate_limit_runtime import get_rate_limiter
    from agentos.infrastructure.throttling.dependency import enforce

    enforce(principal, get_rate_limiter())
    return principal


async def ensure_tenant_active(request: Request, tenant_id: str) -> None:
    """业务路由入口的租户状态校验；租户被暂停/删除时抛 403。

    平台管理面（``require_platform_principal`` 系）刻意不调用本函数——
    租户被暂停后仍要能通过管理端恢复它。守卫未装配（未配置数据库）时跳过。
    """
    guard = getattr(request.app.state.container, "tenant_status_guard", None)
    if guard is not None:
        await guard.ensure_active(tenant_id)


def _forbidden(message: str) -> AuthorizationError:
    return AuthorizationError(message)


async def require_platform_principal(request: Request) -> Principal:
    """平台管理员依赖：认证 + 平台管理员判定 + 租户头处理。

    - 非平台管理员（无论是否携带 X-AgentOS-Tenant 头）→ 403。
    - 平台管理员携带 X-AgentOS-Tenant → bind_tenant(头值)，后续 UoW
      事务/RLS 均作用于该租户。
    - 平台管理员未携带该头 → 保持平台哨兵租户绑定（控制面端点使用；
      租户路由由 require_platform_tenant 单独校验并拒绝）。
    """
    principal = await verify_bearer(request)
    if not is_platform_admin(principal):
        raise _forbidden("仅平台管理员可访问平台管理接口")
    from agentos.infrastructure.postgres.tenant_context import bind_tenant

    header_tenant = request.headers.get(TENANT_HEADER)
    if header_tenant is not None:
        header_tenant = header_tenant.strip()
        if not header_tenant:
            raise _invalid_tenant_header()
        bind_tenant(header_tenant)
    else:
        bind_tenant(principal.tenant_id)
    return principal


async def require_platform_tenant(request: Request) -> str:
    """租户作用域依赖：平台管理员 + 必须携带 X-AgentOS-Tenant 头。

    返回头指定的目标租户标识；该依赖必须与 require_platform_principal
    在同一请求内使用（FastAPI 依赖缓存保证两者拿到同一 Principal 验证
    结果，且 require_platform_principal 已完成租户绑定）。
    """
    header_tenant = (request.headers.get(TENANT_HEADER) or "").strip()
    if not header_tenant:
        raise InvalidTenantHeaderError(
            "缺少 X-AgentOS-Tenant 请求头：该端点需要显式指定目标租户"
        )
    return header_tenant


class InvalidTenantHeaderError(Exception):
    """管理端点缺少或非法的 X-AgentOS-Tenant 请求头。"""


def _invalid_tenant_header() -> InvalidTenantHeaderError:
    return InvalidTenantHeaderError("X-AgentOS-Tenant 请求头不能为空")


async def handle_invalid_tenant_header(
    request: Request, exc: InvalidTenantHeaderError
) -> JSONResponse:
    """X-AgentOS-Tenant 头缺失/非法时返回 400 VALIDATION_ERROR（统一 ErrorResponse）。"""
    import uuid as _uuid

    rid = getattr(request.state, "request_id", None) or str(_uuid.uuid4())
    return JSONResponse(
        status_code=400,
        content=ErrorResponse(
            code="VALIDATION_ERROR",
            message=str(exc),
            request_id=rid,
        ).model_dump(),
    )
