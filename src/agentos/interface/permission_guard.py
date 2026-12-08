"""接口级权限校验依赖。

用法（路由装饰器上声明，请求进入函数体之前完成校验）：

    @router.post("/sessions", dependencies=[require_permission("agentos:api:session:create")])
    async def create_session(principal: PrincipalDep, ...):
        ...

为什么用 ``dependencies=[...]`` 而不是在函数签名里声明：
- 校验发生在端点函数执行之前，等价于 AOP 的 before advice；
- FastAPI 把该依赖挂在 ``route.dependencies`` 上，启动时可以据此扫描出
  全量权限码并注册到 chat-auth，不会出现「路由改了、注册漏了」的漂移。

校验数据来源是本地授权快照，执行期不请求 chat-auth。快照缺失即拒绝。
"""

from __future__ import annotations

from typing import Any

from fastapi import Depends, HTTPException, Request

from agentos.domain.tool_authorization import SYSTEM_CODE
from agentos.interface.auth_deps import bound_tenant_id, get_principal
from agentos.security.ports import Principal

# 依赖函数上的权限码属性名，供启动扫描使用。
PERMISSION_CODE_ATTR = "__agentos_permission_code__"

# 模块级单例：避免在函数默认值里调用 Depends（B008），也保证多个权限依赖
# 共享同一个 get_principal，FastAPI 因此只验一次签。
_PRINCIPAL_DEPENDENCY = Depends(get_principal)


async def _authorize(request: Request, principal: Principal, code: str) -> None:
    """按权限码查授权快照；未授权即 403。

    优先读进程内缓存（零 IO）；未命中时回退查一次库，兼容进程刚启动、
    租户尚未同步等场景。

    令牌归属应用必须与 AgentOS 一致：chat-auth 的角色按 ``app_id`` 隔离，
    「用户拥有哪些权限码」是站在某个应用视角计算的结果。若接受其他应用
    签发给同一用户的令牌，等于让那个应用的授权范围顺带获得 AgentOS 的
    访问权，应用隔离形同虚设。机器令牌（client_credentials）由调用方显式
    指定目标系统，不在此限。
    """
    if not principal.is_machine and principal.app_id and principal.app_id != SYSTEM_CODE:
        raise HTTPException(
            status_code=403,
            detail=f"令牌签发给应用 {principal.app_id}，不能访问 {SYSTEM_CODE}",
        )

    from agentos.interface.platform_auth import is_platform_admin

    # 平台管理员机器令牌（如 Console BFF 持有 agentos.platform.manage scope）
    # 属于平台管理通道，不受单租户人类用户授权快照表的限制。
    if principal.is_machine and is_platform_admin(principal):
        return

    container = request.app.state.container
    tenant_id = bound_tenant_id(principal)

    cache = getattr(container, "authorization_cache", None)
    if cache is not None:
        cached = cache.permissions_for(tenant_id, principal.user_id)
        if cached is not None:
            if code not in cached:
                raise HTTPException(status_code=403, detail=f"权限不足：需要 {code}")
            return

    uow_factory = container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")

    async with uow_factory() as uow:
        allowed = await uow.authorization_snapshot.authorized_permissions(
            tenant_id, principal.user_id, [code], SYSTEM_CODE
        )
    if code not in allowed:
        # 统一文案，不透露资源是否存在。
        raise HTTPException(status_code=403, detail=f"权限不足：需要 {code}")


def require_permission(code: str) -> Any:
    """构造接口级权限依赖，并把权限码挂到依赖函数上供启动扫描。"""

    # 每个权限码需要独立的函数对象，否则多个接口共享同一个属性会互相覆盖。
    async def _checker(
        request: Request,
        principal: Principal = _PRINCIPAL_DEPENDENCY,
    ) -> None:
        await _authorize(request, principal, code)

    setattr(_checker, PERMISSION_CODE_ATTR, code)
    return Depends(_checker)


def collect_permission_codes(routes: Any) -> list[str]:
    """从已挂载的路由中收集全部接口权限码。

    权限码声明在路由装饰器的 dependencies 上，因此扫描结果与真实生效的
    校验完全一致——不存在「注册了什么」和「检查了什么」对不上的可能。
    """
    codes: set[str] = set()
    for route in routes:
        for dependency in getattr(route, "dependencies", None) or ():
            code = getattr(getattr(dependency, "dependency", None), PERMISSION_CODE_ATTR, None)
            if isinstance(code, str) and code:
                codes.add(code)
    return sorted(codes)
