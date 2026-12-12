"""工具清单管理路由：列出、查看、上线、下线。

路由：
  GET  /v1/tools              列出本租户可见工具（含平台内置），可按来源/状态过滤
  GET  /v1/tools/{tool_id}    查询单个工具详情
  POST /v1/tools/{tool_id}/disable  下线（之后新调用被拒绝）
  POST /v1/tools/{tool_id}/enable   重新上线

规则：
- 需要认证；作用域为本租户（平台内置工具对所有租户可见、可各自下线）。
- 平台管理员可携带 ``X-AgentOS-Tenant: <slug>`` 把作用域切到指定租户，
  管理控制台据此查看/操作各租户的工具清单；普通租户携带该头一律 403。
- 上下线是运维动作而非删除：历史事件与会话配置保持不变，重新上线即恢复。
- 平台管理域（跨租户）不在此路由，见 /v1/admin。
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.application.tool_registry_service import ToolPage, ToolRegistryService
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tool import Tool, ToolOrigin, ToolStatus
from agentos.interface.auth_deps import PrincipalDep, bound_tenant_id
from agentos.interface.permission_guard import require_permission
from agentos.interface.platform_auth import is_platform_admin

router = APIRouter(prefix="/v1/tools", tags=["工具"])


# ── 认证依赖 ─────────────────────────────────────────────────────────────
_bound_tenant_id = bound_tenant_id


# ── DTO ──────────────────────────────────────────────────────────────────


class ToolResponse(BaseModel):
    id: uuid.UUID = Field(..., description="工具唯一标识")
    name: str = Field(..., description="工具名称，模型调用时使用")
    display_name: str = Field(..., description="展示名称")
    description: str = Field(..., description="工具用途描述")
    version: str = Field(..., description="工具版本")
    status: str = Field(..., description="状态：draft / active / deprecated / disabled")
    origin: str = Field(..., description="来源：builtin（内置）/ external（插件上传）")
    risk_level: str = Field(..., description="风险等级")
    runtime_endpoint: str = Field(..., description="执行端点")
    owner_tenant_id: str = Field(..., description="工具归属租户；内置工具为 __platform__")
    input_schema: dict[str, Any] = Field(default_factory=dict, description="入参 JSON Schema")
    required_permissions: list[str] = Field(
        default_factory=list, description="调用该 AgentOS 工具所需的用户权限码"
    )
    available: bool = Field(..., description="当前是否可被调用（status=active）")
    created_at: str = Field(..., description="创建时间（UTC）")
    updated_at: str = Field(..., description="最后更新时间（UTC）")


class ToolPageResponse(BaseModel):
    items: list[ToolResponse]
    total: int


def _permissions_of(tool: Tool) -> list[str]:
    raw = tool.metadata.get("required_permissions")
    if not isinstance(raw, (list, tuple)):
        return []
    return [str(item) for item in raw if isinstance(item, str)]


def _to_response(tool: Tool) -> ToolResponse:
    return ToolResponse(
        id=tool.id,
        name=tool.name,
        display_name=tool.display_name,
        description=tool.description,
        version=tool.version,
        status=tool.status.value,
        origin=tool.origin.value,
        risk_level=tool.risk_level.value,
        runtime_endpoint=tool.runtime_endpoint,
        owner_tenant_id=tool.tenant_id,
        input_schema=tool.schema.input_schema,
        required_permissions=_permissions_of(tool),
        available=tool.is_callable,
        created_at=tool.created_at.isoformat(),
        updated_at=tool.updated_at.isoformat(),
    )


def _get_service(request: Request) -> ToolRegistryService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return ToolRegistryService(uow_factory=uow_factory)


def _parse_origin(raw: str | None) -> ToolOrigin | None:
    """非法来源值返回 400 而不是静默忽略，避免客户端误以为过滤生效。"""
    if raw is None:
        return None
    try:
        return ToolOrigin(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"未知工具来源：{raw}") from None


def _parse_status(raw: str | None) -> ToolStatus | None:
    if raw is None:
        return None
    try:
        return ToolStatus(raw)
    except ValueError:
        raise HTTPException(status_code=400, detail=f"未知工具状态：{raw}") from None


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.get(
    "", dependencies=[require_permission("agentos:api:tool:read")], response_model=ToolPageResponse
)
async def list_tools(
    request: Request,
    principal: PrincipalDep,
    origin: Annotated[str | None, Query(description="按来源过滤：builtin / external")] = None,
    status: Annotated[str | None, Query(description="按状态过滤：active / disabled …")] = None,
    q: Annotated[
        str | None, Query(description="关键字搜索：匹配名称、展示名与描述（不区分大小写）")
    ] = None,
    plugin: Annotated[
        str | None, Query(description="按插件过滤：插件 manifest_name，只返回该插件声明的工具")
    ] = None,
    authorized_only: Annotated[
        bool, Query(description="是否仅返回当前用户有权调用的已启用工具")
    ] = False,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> ToolPageResponse:
    """列出本租户可见的工具清单（含平台内置工具）。"""
    bypass_tool_scope = principal.is_machine and is_platform_admin(principal)
    page: ToolPage = await _get_service(request).list_tools(
        tenant_id=_bound_tenant_id(principal),
        origin=_parse_origin(origin),
        status=_parse_status(status),
        query=q,
        plugin=plugin,
        limit=limit,
        offset=offset,
        authorized_only=authorized_only,
        user_id=principal.user_id,
        bypass_tool_scope=bypass_tool_scope,
    )
    return ToolPageResponse(items=[_to_response(t) for t in page.items], total=page.total)


@router.get(
    "/{tool_id}",
    dependencies=[require_permission("agentos:api:tool:read")],
    response_model=ToolResponse,
)
async def get_tool(tool_id: uuid.UUID, request: Request, principal: PrincipalDep) -> ToolResponse:
    """查询单个工具详情。"""
    try:
        tool = await _get_service(request).get_tool(
            tenant_id=_bound_tenant_id(principal), tool_id=tool_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="工具不存在") from None
    return _to_response(tool)


@router.post(
    "/{tool_id}/disable",
    dependencies=[require_permission("agentos:api:tool:update")],
    response_model=ToolResponse,
)
async def disable_tool(
    tool_id: uuid.UUID, request: Request, principal: PrincipalDep
) -> ToolResponse:
    """下线工具：之后的新调用被拒绝，可随时重新上线。"""
    try:
        tool = await _get_service(request).disable_tool(
            tenant_id=_bound_tenant_id(principal), tool_id=tool_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="工具不存在") from None
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    return _to_response(tool)


@router.post(
    "/{tool_id}/enable",
    dependencies=[require_permission("agentos:api:tool:update")],
    response_model=ToolResponse,
)
async def enable_tool(
    tool_id: uuid.UUID, request: Request, principal: PrincipalDep
) -> ToolResponse:
    """重新上线工具：恢复可调用。"""
    try:
        tool = await _get_service(request).enable_tool(
            tenant_id=_bound_tenant_id(principal), tool_id=tool_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="工具不存在") from None
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    return _to_response(tool)


__all__ = ["router"]
