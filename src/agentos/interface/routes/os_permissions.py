"""OS 基座权限管理路由：工具侧的部门范围与角色范围。

路由：
  GET    /v1/os/tools/{tool_name}/dept-scope       查询工具的数据可见部门
  PUT    /v1/os/tools/{tool_name}/dept-scope       整体替换工具的数据可见部门
  GET    /v1/os/tools/{tool_name}/role-scope       查询工具的角色范围
  PUT    /v1/os/tools/{tool_name}/role-scope       整体替换工具的角色范围

规则：
- 用户拥有哪个权限码由 chat-auth 决定，AgentOS 只保存授权副本；这里维护的是
  「工具一侧」的约束，执行期把两边求交。
- 范围留空表示不限定，这是唯一不改变既有行为的配置方式。
- 仅平台管理员可访问，且必须携带 ``X-AgentOS-Tenant``：范围按租户隔离，
  没有目标租户的写入是无意义甚至有害的。守门复用 ``platform_auth`` 的两个依赖，
  与 /v1/admin 保持一致（非管理员 403，缺租户头 400）。
- 变更即写审计（os_tool_grant_audit），操作人取令牌里的 user_id。
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from agentos.application.tool_authorization_service import ToolAuthorizationService
from agentos.interface.platform_auth import require_platform_principal, require_platform_tenant
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1/os", tags=["OS 基座权限"])

AdminPrincipalDep = Annotated[Principal, Depends(require_platform_principal)]
AdminTenantDep = Annotated[str, Depends(require_platform_tenant)]


# ── DTO ──────────────────────────────────────────────────────────────────


class ToolDeptScopeResponse(BaseModel):
    tool_name: str = Field(..., description="工具名")
    dept_ids: list[str] = Field(
        ..., description="限定的部门主键；空列表表示不限定部门（全租户可用）"
    )


class SetToolDeptScopeRequest(BaseModel):
    dept_ids: list[str] = Field(
        default_factory=list, description="限定的部门主键；传空列表表示取消限定"
    )
    reason: str = Field("", description="调整原因，写入审计")


class ToolRoleScopeResponse(BaseModel):
    tool_name: str = Field(..., description="工具名")
    role_codes: list[str] = Field(
        ..., description="限定的角色编码；空列表表示不限定角色（全租户可用）"
    )


class SetToolRoleScopeRequest(BaseModel):
    role_codes: list[str] = Field(
        default_factory=list, description="限定的角色编码；传空列表表示取消限定"
    )
    reason: str = Field("", description="调整原因，写入审计")


def _get_service(request: Request) -> ToolAuthorizationService:
    container = request.app.state.container
    uow_factory = container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return ToolAuthorizationService(
        uow_factory=uow_factory,
        cache=getattr(container, "authorization_cache", None),
    )


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.get("/tools/{tool_name}/dept-scope", response_model=ToolDeptScopeResponse)
async def get_tool_dept_scope(
    tool_name: str,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolDeptScopeResponse:
    """查询工具的数据可见部门；空列表表示不限定部门。"""
    dept_ids = await _get_service(request).list_dept_scope(
        tenant_id=tenant_id, tool_name=tool_name
    )
    return ToolDeptScopeResponse(tool_name=tool_name, dept_ids=dept_ids)


@router.put("/tools/{tool_name}/dept-scope", response_model=ToolDeptScopeResponse)
async def set_tool_dept_scope(
    tool_name: str,
    body: SetToolDeptScopeRequest,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolDeptScopeResponse:
    """整体替换工具的数据可见部门。

    与权限码是两道独立的闸：权限码决定「有没有这个能力」，部门范围决定在哪些
    部门的可见数据上可用。传空列表等于取消限定，恢复为全租户可用。
    """
    service = _get_service(request)
    await service.set_dept_scope(
        tenant_id=tenant_id,
        tool_name=tool_name,
        dept_ids=body.dept_ids,
        actor=principal.user_id,
        reason=body.reason,
    )
    dept_ids = await service.list_dept_scope(tenant_id=tenant_id, tool_name=tool_name)
    return ToolDeptScopeResponse(tool_name=tool_name, dept_ids=dept_ids)


@router.get("/tools/{tool_name}/role-scope", response_model=ToolRoleScopeResponse)
async def get_tool_role_scope(
    tool_name: str,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolRoleScopeResponse:
    """查询工具的角色范围；空列表表示不限定角色。"""
    role_codes = await _get_service(request).list_role_scope(
        tenant_id=tenant_id, tool_name=tool_name
    )
    return ToolRoleScopeResponse(tool_name=tool_name, role_codes=role_codes)


@router.put("/tools/{tool_name}/role-scope", response_model=ToolRoleScopeResponse)
async def set_tool_role_scope(
    tool_name: str,
    body: SetToolRoleScopeRequest,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolRoleScopeResponse:
    """整体替换工具的角色范围。

    角色编码与 chat-auth 保持一致（按应用隔离的 role_code）。与权限码是两道闸：
    权限码决定「有没有这个能力」，角色范围决定「哪些身份可以使用这个能力」。
    传空列表等于取消限定。
    """
    service = _get_service(request)
    await service.set_role_scope(
        tenant_id=tenant_id,
        tool_name=tool_name,
        role_codes=body.role_codes,
        actor=principal.user_id,
        reason=body.reason,
    )
    role_codes = await service.list_role_scope(tenant_id=tenant_id, tool_name=tool_name)
    return ToolRoleScopeResponse(tool_name=tool_name, role_codes=role_codes)


__all__ = ["router"]
