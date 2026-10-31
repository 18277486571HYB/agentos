"""OS 基座权限管理路由：用户 × 内部工具的授权与可见范围。

路由：
  GET    /v1/os/tool-grants                        列出授权行（可按用户/工具过滤）
  POST   /v1/os/tool-grants                        授予某用户使用某个工具（幂等）
  DELETE /v1/os/tool-grants                        撤销授权（幂等）
  PUT    /v1/os/tools/{tool_name}/visibility       调整工具可见范围（public/internal）

规则：
- 这是 AgentOS 自己的权限管理，与 chat-auth 的业务授权无关：chat-auth 决定
  「这个人能不能进业务系统」，这里决定「这个人发起的会话能不能用到某个插件」。
- 仅平台管理员可访问，且必须携带 ``X-AgentOS-Tenant``：授权行按租户隔离，
  没有目标租户的写入是无意义甚至有害的。守门复用 ``platform_auth`` 的两个依赖，
  与 /v1/admin 保持一致（非管理员 403，缺租户头 400）。
- 变更即写审计（os_tool_grant_audit），操作人取令牌里的 user_id。
- 撤销返回 ``revoked: false`` 表示本来就没有这条授权：撤销是期望状态操作，
  并发下重复撤销不应报错。
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.application.tool_authorization_service import ToolAuthorizationService
from agentos.domain.tool import ToolVisibility
from agentos.domain.tool_authorization import ToolGrant
from agentos.interface.platform_auth import require_platform_principal, require_platform_tenant
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1/os", tags=["OS 基座权限"])

AdminPrincipalDep = Annotated[Principal, Depends(require_platform_principal)]
AdminTenantDep = Annotated[str, Depends(require_platform_tenant)]


# ── DTO ──────────────────────────────────────────────────────────────────


class ToolGrantResponse(BaseModel):
    tenant_id: str = Field(..., description="授权生效的租户")
    user_id: str = Field(..., description="被授权的用户标识")
    tool_name: str = Field(..., description="被授权的工具名（跨版本稳定）")
    granted_by: str = Field(..., description="最近一次授予的操作人")
    reason: str = Field(..., description="授予原因")
    created_at: datetime | None = Field(None, description="首次授予时间（UTC）")


class ToolGrantPageResponse(BaseModel):
    items: list[ToolGrantResponse]
    total: int


class GrantToolRequest(BaseModel):
    user_id: str = Field(..., min_length=1, description="被授权的用户标识")
    tool_name: str = Field(..., min_length=1, description="工具名")
    reason: str = Field("", description="授予原因，写入审计")


class RevokeToolResponse(BaseModel):
    revoked: bool = Field(..., description="true 表示确实删除了授权行；false 表示本来就没有")


class SetVisibilityRequest(BaseModel):
    visibility: str = Field(..., description="public（对全体开放）或 internal（需逐个授权）")
    reason: str = Field("", description="调整原因，写入审计")


class ToolVisibilityResponse(BaseModel):
    tool_name: str = Field(..., description="工具名")
    visibility: str = Field(..., description="调整后的可见范围")


def _to_grant(grant: ToolGrant) -> ToolGrantResponse:
    return ToolGrantResponse(
        tenant_id=grant.tenant_id,
        user_id=grant.user_id,
        tool_name=grant.tool_name,
        granted_by=grant.granted_by,
        reason=grant.reason,
        created_at=grant.created_at,
    )


def _get_service(request: Request) -> ToolAuthorizationService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return ToolAuthorizationService(
        uow_factory=uow_factory,
        visibility_sync=getattr(request.app.state.container, "tool_visibility_sync", None),
    )


def _parse_visibility(raw: str) -> ToolVisibility:
    try:
        return ToolVisibility(raw)
    except ValueError:
        raise HTTPException(
            status_code=400, detail=f"未知可见范围：{raw}（可选 public / internal）"
        ) from None


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.get("/tool-grants", response_model=ToolGrantPageResponse)
async def list_tool_grants(
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
    user_id: Annotated[str | None, Query(description="只看该用户的授权")] = None,
    tool_name: Annotated[str | None, Query(description="只看该工具的授权")] = None,
) -> ToolGrantPageResponse:
    """列出本租户的授权行。"""
    grants = await _get_service(request).list_grants(
        tenant_id=tenant_id, user_id=user_id, tool_name=tool_name
    )
    return ToolGrantPageResponse(items=[_to_grant(g) for g in grants], total=len(grants))


@router.post("/tool-grants", response_model=ToolGrantResponse)
async def grant_tool(
    body: GrantToolRequest,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolGrantResponse:
    """授予某用户使用某个工具；重复授予只刷新操作人与原因。"""
    service = _get_service(request)
    await service.grant(
        tenant_id=tenant_id,
        user_id=body.user_id,
        tool_name=body.tool_name,
        actor=principal.user_id,
        reason=body.reason,
    )
    grants = await service.list_grants(
        tenant_id=tenant_id, user_id=body.user_id, tool_name=body.tool_name
    )
    if not grants:
        # grant 已成功提交，理论上必然能读回；读不到说明存储异常，不要伪造响应。
        raise HTTPException(status_code=500, detail="授权已提交但读取失败，请重试查询")
    return _to_grant(grants[0])


@router.delete("/tool-grants", response_model=RevokeToolResponse)
async def revoke_tool(
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
    user_id: Annotated[str, Query(description="被授权用户")],
    tool_name: Annotated[str, Query(description="工具名")],
) -> RevokeToolResponse:
    """撤销授权；不影响会话本身，运行时下一轮加载即不再注入该工具。"""
    revoked = await _get_service(request).revoke(
        tenant_id=tenant_id,
        user_id=user_id,
        tool_name=tool_name,
        actor=principal.user_id,
    )
    return RevokeToolResponse(revoked=revoked)


@router.put("/tools/{tool_name}/visibility", response_model=ToolVisibilityResponse)
async def set_tool_visibility(
    tool_name: str,
    body: SetVisibilityRequest,
    request: Request,
    principal: AdminPrincipalDep,
    tenant_id: AdminTenantDep,
) -> ToolVisibilityResponse:
    """调整工具可见范围：internal 之后，未单独授权的用户将无法使用该工具。"""
    visibility = _parse_visibility(body.visibility)
    await _get_service(request).set_visibility(
        tenant_id=tenant_id,
        tool_name=tool_name,
        visibility=visibility,
        actor=principal.user_id,
        reason=body.reason,
    )
    return ToolVisibilityResponse(tool_name=tool_name, visibility=visibility.value)


__all__ = ["router"]
