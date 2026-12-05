"""插件管理 HTTP 路由：上传、安装、卸载、列表。

路由：
  POST   /v1/plugins                     上传插件（直接 ACTIVE，无审核）
  POST   /v1/plugins/package/preview     解析 zip 插件包（只解析，不入库）
  POST   /v1/plugins/package             上传 zip 插件包（解析 → 入库 → 可选安装）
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
- zip 包只在内存解析、不落盘、不执行包内代码；包结构与限制见
  ``application/plugin_package.py``。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from pydantic import BaseModel, Field

from agentos.application.plugin_package import (
    MAX_PACKAGE_BYTES,
    PluginPackage,
    parse_plugin_package,
)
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

LOGGER = logging.getLogger(__name__)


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
    manifest_name: str = Field(
        ..., description="插件唯一标识符（反向域名格式，如 com.mycompany.myplugin）"
    )
    display_name: str
    version: str = "1.0.0"
    description: str = ""
    tools: list[ToolDefinitionInput] = Field(default_factory=list)
    required_permissions: list[str] = Field(
        default_factory=list, description="调用插件工具所需的 AgentOS 用户权限码"
    )
    entry_endpoint: str = Field(
        ...,
        description=(
            "插件运行时端点：内置工具用 inprocess://xxx，"
            "外部 MCP 插件用 https://host/path（Streamable HTTP）"
        ),
    )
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
    builtin: bool
    created_at: str
    updated_at: str


class PackageToolPreview(BaseModel):
    name: str
    description: str
    risk_level: str
    input_schema: dict[str, Any]


class PluginPackagePreview(BaseModel):
    """zip 解析结果：前端据此让用户确认，再决定是否入库。"""

    manifest_name: str
    display_name: str
    version: str
    description: str
    entry_endpoint: str
    required_permissions: list[str]
    tools: list[PackageToolPreview]
    manifest_file: str
    ignored_files: list[str] = Field(
        default_factory=list, description="包内未被解析的非 JSON 文件（如 README）"
    )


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
        builtin=plugin.builtin,
        created_at=plugin.created_at.isoformat(),
        updated_at=plugin.updated_at.isoformat(),
    )


def _get_service(request: Request) -> PluginService:
    from agentos.infrastructure.mcp.tool_executor import McpToolLister

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="服务未就绪")
    config = request.app.state.config
    return PluginService(
        uow_factory=uow_factory,
        endpoint_allowlist=config.plugin_endpoint_allowlist,
        require_review=config.plugin_require_review,
        tool_lister=McpToolLister(),
    )


async def _propagate_to_tenant_databases(request: Request, tenant_id: str) -> None:
    """平台作用域的写操作要传播到租户库，否则租户侧看不到插件工具。

    分库模式下控制库与租户库是不同数据库，工具可见性 SQL 只在单库内生效；
    不传播的话租户会话的工具清单里不会出现刚装的工具。传播失败不回滚已提交
    的插件（启动时还会再同步一遍），只记录日志。
    """
    if tenant_id != PLATFORM_TENANT_ID:
        return
    sync = getattr(request.app.state.container, "plugin_sync", None)
    if sync is None:
        return
    try:
        await sync.sync_all()
    except Exception:
        LOGGER.exception("平台插件向租户库传播失败（API 重启时会重试）")


# ── zip 插件包 ────────────────────────────────────────────────────────────


async def _read_package(file: UploadFile) -> PluginPackage:
    """读取上传的 zip 并解析；先按声明大小拒绝，避免整包读进内存。"""
    declared = getattr(file, "size", None)
    if isinstance(declared, int) and declared > MAX_PACKAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"插件包过大（{declared} 字节），上限为 {MAX_PACKAGE_BYTES} 字节",
        )
    data = await file.read(MAX_PACKAGE_BYTES + 1)
    if len(data) > MAX_PACKAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"插件包过大，上限为 {MAX_PACKAGE_BYTES} 字节",
        )
    # zip 解析是同步 CPU 操作，防御性 offload 到线程池，不阻塞事件循环。
    return await asyncio.to_thread(parse_plugin_package, data)


def _preview_response(package: PluginPackage) -> PluginPackagePreview:
    return PluginPackagePreview(
        manifest_name=package.manifest_name,
        display_name=package.display_name,
        version=package.version,
        description=package.description,
        entry_endpoint=package.entry_endpoint,
        required_permissions=list(package.required_permissions),
        tools=[
            PackageToolPreview(
                name=tool["name"],
                description=tool["description"],
                risk_level=tool["risk_level"],
                input_schema=tool["input_schema"],
            )
            for tool in package.tools
        ],
        manifest_file=package.manifest_file,
        ignored_files=list(package.ignored_files),
    )


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.post("", response_model=PluginResponse, status_code=201)
async def upload_plugin(
    body: UploadPluginRequest, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """上传插件 manifest；默认直接进入 ACTIVE，启用审核时进入 PENDING_REVIEW。"""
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
            required_permissions=body.required_permissions,
            entry_endpoint=body.entry_endpoint,
            metadata=body.metadata,
            actor=principal.user_id,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await _propagate_to_tenant_databases(request, tenant_id)
    return _to_response(plugin)


@router.post("/package/preview", response_model=PluginPackagePreview)
async def preview_plugin_package(
    request: Request,
    principal: PlatformPrincipalDep,
    file: Annotated[UploadFile, File(description="插件 zip 包，结构见 docs/api/README.md")],
) -> PluginPackagePreview:
    """解析 zip 插件包但不写入：返回清单与工具清单，供上传前确认。"""
    return _preview_response(await _read_package(file))


@router.post("/package", response_model=PluginResponse, status_code=201)
async def upload_plugin_package(
    request: Request,
    principal: PlatformPrincipalDep,
    file: Annotated[UploadFile, File(description="插件 zip 包，结构见 docs/api/README.md")],
    install: bool = True,
) -> PluginResponse:
    """上传 zip 插件包：解析 → 入库 →（默认）直接安装。

    ``install=false`` 时只入库为 ``active``，与手动上传 manifest 的行为一致。
    """
    package = await _read_package(file)
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.upload_plugin(
            tenant_id=tenant_id,
            manifest_name=package.manifest_name,
            display_name=package.display_name,
            version=package.version,
            description=package.description,
            tools=package.tools,
            required_permissions=package.required_permissions,
            entry_endpoint=package.entry_endpoint,
            metadata={
                "package": True,
                "package_manifest": package.manifest_file,
                "package_ignored_files": package.ignored_files,
            },
            actor=principal.user_id,
        )
        if install:
            plugin = await service.install_plugin(plugin_id=plugin.id, tenant_id=tenant_id)
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    await _propagate_to_tenant_databases(request, tenant_id)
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
        plugin = await service.get_plugin(plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id)
    except (NotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="插件不存在") from exc
    return _to_response(plugin)


@router.post("/{plugin_id}/approve", response_model=PluginResponse)
async def approve_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """审批插件（PENDING_REVIEW → ACTIVE）。

    仅在 ``AGENTOS_PLUGIN_REQUIRE_REVIEW=true`` 时插件会进入待审批状态；
    审批人身份取自令牌，便于审计「谁批准了这个插件」。
    """
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.approve_plugin(plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="插件不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    LOGGER.info(
        "插件已审批",
        extra={"plugin_id": str(plugin.id), "tenant_id": tenant_id, "actor": principal.user_id},
    )
    await _propagate_to_tenant_databases(request, tenant_id)
    return _to_response(plugin)


@router.post("/{plugin_id}/install", response_model=PluginResponse)
async def install_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """安装插件：状态从 ACTIVE 变为 INSTALLED，工具写入注册表，立即可用。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.install_plugin(plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="插件不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await _propagate_to_tenant_databases(request, tenant_id)
    return _to_response(plugin)


@router.post("/{plugin_id}/uninstall", response_model=PluginResponse)
async def uninstall_plugin(
    plugin_id: str, request: Request, principal: PlatformPrincipalDep
) -> PluginResponse:
    """卸载插件：工具标记为不可用，Agent 不再能调用该插件的工具。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        plugin = await service.uninstall_plugin(plugin_id=uuid.UUID(plugin_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="插件不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    await _propagate_to_tenant_databases(request, tenant_id)
    return _to_response(plugin)
