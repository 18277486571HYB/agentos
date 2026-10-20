"""插件管理 HTTP 路由：上传、安装、卸载、列表。

路由：
  POST   /v1/plugins                     上传插件（直接 ACTIVE，无审核）
  GET    /v1/plugins                     列出插件
  GET    /v1/plugins/{plugin_id}         查询单个插件
  POST   /v1/plugins/{plugin_id}/install 安装插件
  POST   /v1/plugins/{plugin_id}/uninstall 卸载插件

规则：
- 仅平台管理员可访问：插件是平台级安装包，装上后其工具对租户可见，
  属于运维动作而非租户自助操作。
- 作用域默认平台哨兵租户 ``__platform__``（内置插件归属）；平台管理员
  可携带 ``X-AgentOS-Tenant: <slug>`` 把作用域切到指定租户，安装租户
  自有插件。普通租户令牌一律 403。
- 认证之前该路由没有 Bearer 校验，任何能连通 API 端口的请求都能上传或
  卸载平台插件；此处按 ``routes/admin.py`` 的口径补齐。
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from agentos.application.plugin_service import PluginService
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.plugin import PluginStatus
from agentos.interface.platform_auth import (
    PLATFORM_TENANT_ID,
    TENANT_HEADER,
    is_platform_admin,
    verify_bearer,
)
from agentos.security.ports import AuthorizationError, Principal

router = APIRouter(prefix="/v1/plugins", tags=["plugins"])


# ── 认证依赖 ─────────────────────────────────────────────────────────────

async def get_platform_principal(request: Request) -> Principal:
    """平台管理员认证：验令牌 + 角色判定 + 绑定数据作用域。

    作用域取值与 ``routes/admin.py`` 不同：admin 无头时绑定令牌自带租户，
    这里无头时绑定平台哨兵租户——插件默认是平台级安装包，保持认证补齐
    之前的行为（``__platform__``），只是不再允许匿名调用。
    """
    from agentos.infrastructure.postgres.tenant_context import bind_tenant

    principal = await verify_bearer(request)
    if not is_platform_admin(principal):
        raise AuthorizationError("仅平台管理员可管理插件")
    header_tenant = (request.headers.get(TENANT_HEADER) or "").strip()
    if header_tenant:
        bind_tenant(header_tenant)
    else:
        bind_tenant(PLATFORM_TENANT_ID)
    return principal


PlatformPrincipalDep = Annotated[Principal, Depends(get_platform_principal)]


def _tenant_id(request: Request) -> str:
    """插件归属租户：平台管理员可用 ``X-AgentOS-Tenant`` 指定，缺省平台级。

    必须与 ``get_platform_principal`` 的绑定值一致，否则 UoW 池路由与
    写入的 tenant_id 会指向不同租户库。
    """
    return (request.headers.get(TENANT_HEADER) or "").strip() or PLATFORM_TENANT_ID


# ── DTOs ──────────────────────────────────────────────────────────────────

class ToolDefinitionInput(BaseModel):
    name: str
    description: str = ""
    input_schema: dict[str, Any] = Field(default_factory=dict)
    risk_level: str = Field(
        default="low",
        description="工具风险等级：low / medium / high / critical；非法值回落 low",
    )


class UploadPluginRequest(BaseModel):
    manifest_name: str = Field(..., description="插件唯一标识符（反向域名格式，如 com.mycompany.myplugin）")
    display_name: str
    version: str = "1.0.0"
    description: str = ""
    tools: list[ToolDefinitionInput] = Field(default_factory=list)
    required_scopes: list[str] = Field(default_factory=list)
    entry_endpoint: str = Field(..., description="插件运行时端点，内置工具用 inprocess://xxx，外部工具用 grpc://host:port")
    metadata: dict[str, Any] = Field(default_factory=dict)


class PluginResponse(BaseModel):
    id: str
    tenant_id: str
    manifest_name: str
    display_name: str
    version: str
    description: str
    tools: list[str]
    entry_endpoint: str
    status: str
    created_at: str
    updated_at: str


def _to_response(plugin: Any) -> PluginResponse:
    return PluginResponse(
        id=str(plugin.id),
        tenant_id=plugin.tenant_id,
        manifest_name=plugin.manifest.name,
        display_name=plugin.manifest.display_name,
        version=plugin.manifest.version,
        description=plugin.manifest.description,
        tools=list(plugin.manifest.tools),
        entry_endpoint=plugin.manifest.entry_endpoint,
        status=plugin.status.value,
        created_at=plugin.created_at.isoformat(),
        updated_at=plugin.updated_at.isoformat(),
    )


def _get_service(request: Request) -> PluginService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="服务未就绪")
    return PluginService(uow_factory=uow_factory)


# ── 路由 ──────────────────────────────────────────────────────────────────

@router.post("", response_model=PluginResponse, status_code=201)
async def upload_plugin(
    body: UploadPluginRequest, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """上传插件 manifest，直接进入 ACTIVE 状态，无需审核。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.upload_plugin(
            tenant_id=tenant_id,
            manifest_name=body.manifest_name,
            display_name=body.display_name,
            version=body.version,
            description=body.description,
            tools=[t.model_dump() for t in body.tools],
            required_scopes=body.required_scopes,
            entry_endpoint=body.entry_endpoint,
            metadata=body.metadata,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return _to_response(plugin)


@router.get("", response_model=list[PluginResponse])
async def list_plugins(
    request: Request,
    principal: PlatformPrincipalDep,
    status: str | None = None,
) -> list[PluginResponse]:
    """列出租户下所有插件（含平台内置插件）。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    status_filter = PluginStatus(status) if status else None
    plugins = await service.list_plugins(tenant_id=tenant_id, status=status_filter)
    return [_to_response(p) for p in plugins]


@router.get("/{plugin_id}", response_model=PluginResponse)
async def get_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """查询单个插件详情。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.get_plugin(
            plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id
        )
    except (NotFoundError, ValueError):
        raise HTTPException(status_code=404, detail="插件不存在")
    return _to_response(plugin)


@router.post("/{plugin_id}/install", response_model=PluginResponse)
async def install_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """安装插件：状态从 ACTIVE 变为 INSTALLED，工具写入注册表，立即可用。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.install_plugin(
            plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="插件不存在")
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return _to_response(plugin)


@router.post("/{plugin_id}/uninstall", response_model=PluginResponse)
async def uninstall_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """卸载插件：工具标记为不可用，Agent 不再能调用该插件的工具。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.uninstall_plugin(
            plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id
        )
    except NotFoundError:
        raise HTTPException(status_code=404, detail="插件不存在")
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return _to_response(plugin)
