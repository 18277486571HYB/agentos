"""Skill 管理 HTTP 路由：上传（manifest / zip 包）、审批、启用、停用、查询、资源。

路由：
  POST   /v1/skills                        上传 Skill manifest
  POST   /v1/skills/package/preview        解析 zip Skill 包（只解析，不入库）
  POST   /v1/skills/package                上传 zip Skill 包
  GET    /v1/skills                        列出 Skill
  GET    /v1/skills/{skill_id}             查询单个 Skill
  GET    /v1/skills/{skill_id}/resources   资源清单
  GET    /v1/skills/{skill_id}/resources/{path:path}  读取资源
  POST   /v1/skills/{skill_id}/approve     审批（PENDING_REVIEW → ACTIVE）
  POST   /v1/skills/{skill_id}/install     启用（DRAFT/DISABLED → ACTIVE）
  POST   /v1/skills/{skill_id}/uninstall   停用（ACTIVE/DRAFT → DISABLED）

规则：
- 仅平台管理员可访问：与插件同口径，Skill 是平台级知识资产。
- 作用域默认平台哨兵租户 ``__platform__``；平台管理员可用
  ``X-AgentOS-Tenant`` 切到指定租户上传租户自有 Skill。普通租户 403。
- Session 中选择 Skill 走普通 Session 权限（sessions 路由），不在这里。
- 安装不写 tool_registry：Skill 是知识包不是执行能力。
"""

from __future__ import annotations

import logging
import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from pydantic import BaseModel, Field

from agentos.application.skill_package import (
    MAX_PACKAGE_BYTES,
    SkillPackage,
    parse_skill_package,
)
from agentos.application.skill_service import SkillService
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.skill import SkillStatus
from agentos.interface.permission_guard import require_permission
from agentos.interface.platform_auth import (
    PLATFORM_TENANT_ID,
    TENANT_HEADER,
    is_platform_admin,
    verify_bearer,
)
from agentos.security.ports import AuthorizationError, Principal

router = APIRouter(prefix="/v1/skills", tags=["skills"])

LOGGER = logging.getLogger(__name__)


# ── 认证依赖 ─────────────────────────────────────────────────────────────


async def get_platform_principal(request: Request) -> Principal:
    """平台管理员认证；与插件路由同口径（无头绑定平台哨兵租户）。"""
    from agentos.infrastructure.postgres.tenant_context import bind_tenant

    principal = await verify_bearer(request)
    if not is_platform_admin(principal):
        raise AuthorizationError("仅平台管理员可管理 Skill")
    header_tenant = (request.headers.get(TENANT_HEADER) or "").strip()
    if header_tenant:
        bind_tenant(header_tenant)
    else:
        bind_tenant(PLATFORM_TENANT_ID)
    return principal


PlatformPrincipal = Annotated[Principal, Depends(get_platform_principal)]


def _tenant_id(request: Request) -> str:
    """Skill 归属租户：平台管理员可用 ``X-AgentOS-Tenant`` 指定，缺省平台级。"""
    return (request.headers.get(TENANT_HEADER) or "").strip() or PLATFORM_TENANT_ID


# ── DTOs ──────────────────────────────────────────────────────────────────


class UploadSkillResourceItem(BaseModel):
    """在线创建/编辑 Skill 时附带的单个文本资源文件。"""

    path: str = Field(..., description="资源相对路径，例如 references/guide.md")
    content: str = Field(..., description="UTF-8 文本内容")


class UploadSkillRequest(BaseModel):
    """manifest 直传：与 zip 包解析结果字段一致。"""

    name: str = Field(..., description="Skill 唯一标识（小写字母/数字/中划线）")
    display_name: str = ""
    description: str = Field(..., description="供模型发现的用途说明")
    instructions: str = Field(..., description="SKILL.md 正文（工作流程与专业知识）")
    version: str = "1.0.0"
    tool_names: list[str] = Field(
        default_factory=list,
        description="声明推荐配合的工具；仅提示，不授予任何执行权限",
    )
    resources: list[UploadSkillResourceItem] = Field(
        default_factory=list,
        description="附带资源文件清单（用于在线编辑与发布新版本）",
    )
    metadata: dict[str, Any] = Field(default_factory=dict)


class SkillResourceResponse(BaseModel):
    path: str
    content_hash: str
    created_at: str


class SkillResponse(BaseModel):
    id: str
    tenant_id: str
    name: str
    display_name: str
    description: str
    version: str
    status: str
    tool_names: list[str]
    content_hash: str
    source: str
    created_by: str | None
    created_at: str
    updated_at: str


class SkillDetailResponse(SkillResponse):
    """单个 Skill 详情：在摘要基础上补充完整的 SKILL.md 正文与元数据。"""

    instructions: str
    metadata: dict[str, Any] = Field(default_factory=dict)


class SkillPackagePreview(BaseModel):
    """zip 解析结果：前端据此让用户确认，再决定是否入库。"""

    name: str
    display_name: str
    description: str
    version: str
    tool_names: list[str]
    resources: list[str]
    content_hash: str
    manifest_file: str
    ignored_files: list[str] = Field(
        default_factory=list, description="包内未收录的非文本文件（第一版不收二进制）"
    )


def _to_response(skill: Any) -> SkillResponse:
    return SkillResponse(
        id=str(skill.id),
        tenant_id=skill.tenant_id,
        name=skill.name,
        display_name=skill.display_name,
        description=skill.description,
        version=skill.version,
        status=skill.status.value,
        tool_names=list(skill.tool_names),
        content_hash=skill.content_hash,
        source=skill.source,
        created_by=skill.created_by,
        created_at=skill.created_at.isoformat(),
        updated_at=skill.updated_at.isoformat(),
    )


def _to_detail_response(skill: Any) -> SkillDetailResponse:
    return SkillDetailResponse(
        id=str(skill.id),
        tenant_id=skill.tenant_id,
        name=skill.name,
        display_name=skill.display_name,
        description=skill.description,
        version=skill.version,
        status=skill.status.value,
        tool_names=list(skill.tool_names),
        content_hash=skill.content_hash,
        source=skill.source,
        created_by=skill.created_by,
        created_at=skill.created_at.isoformat(),
        updated_at=skill.updated_at.isoformat(),
        instructions=skill.instructions,
        metadata=dict(skill.metadata or {}),
    )


def _get_service(request: Request) -> SkillService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="服务未就绪")
    config = request.app.state.config
    require_review = bool(getattr(config, "skill_require_review", False))
    # 平台 Skill 传播的目标租户枚举器：分库模式枚举租户库，单库模式为空列表
    # （不产出同步消息，传播空操作）。
    sync_targets_provider = getattr(request.app.state.container, "skill_sync_targets", None)
    return SkillService(
        uow_factory=uow_factory,
        require_review=require_review,
        sync_targets_provider=sync_targets_provider,
    )


# ── zip Skill 包 ──────────────────────────────────────────────────────────


async def _read_package(file: UploadFile) -> SkillPackage:
    declared = getattr(file, "size", None)
    if isinstance(declared, int) and declared > MAX_PACKAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"Skill 包过大（{declared} 字节），上限为 {MAX_PACKAGE_BYTES} 字节",
        )
    data = await file.read(MAX_PACKAGE_BYTES + 1)
    if len(data) > MAX_PACKAGE_BYTES:
        raise HTTPException(
            status_code=413, detail=f"Skill 包过大，上限为 {MAX_PACKAGE_BYTES} 字节"
        )
    return parse_skill_package(data)


def _preview_response(package: SkillPackage) -> SkillPackagePreview:
    return SkillPackagePreview(
        name=package.name,
        display_name=package.display_name,
        description=package.description,
        version=package.version,
        tool_names=list(package.tool_names),
        resources=[path for path, _ in package.resources],
        content_hash=package.content_hash,
        manifest_file=package.manifest_file,
        ignored_files=list(package.ignored_files),
    )


# ── 路由 ──────────────────────────────────────────────────────────────────


@router.post(
    "",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillResponse,
    status_code=201,
)
async def upload_skill(
    body: UploadSkillRequest, request: Request, principal: PlatformPrincipal
) -> SkillResponse:
    """上传 Skill manifest；默认直接 ACTIVE，启用审核时进入 PENDING_REVIEW。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.upload_skill(
            tenant_id=tenant_id,
            name=body.name,
            display_name=body.display_name or body.name,
            description=body.description,
            instructions=body.instructions,
            version=body.version,
            tool_names=body.tool_names,
            resources=[(r.path, r.content) for r in body.resources],
            metadata=body.metadata,
            created_by=principal.user_id,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(skill)


@router.post(
    "/package/preview",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillPackagePreview,
)
async def preview_skill_package(
    request: Request,
    principal: PlatformPrincipal,
    file: Annotated[UploadFile, File(description="Skill zip 包（Agent Skills 目录格式）")],
) -> SkillPackagePreview:
    """解析 zip Skill 包但不写入：返回清单与资源列表，供上传前确认。"""
    return _preview_response(await _read_package(file))


@router.post(
    "/package",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillResponse,
    status_code=201,
)
async def upload_skill_package(
    request: Request,
    principal: PlatformPrincipal,
    file: Annotated[UploadFile, File(description="Skill zip 包（Agent Skills 目录格式）")],
) -> SkillResponse:
    """上传 zip Skill 包：解析 → 正文与资源一次入库。"""
    package = await _read_package(file)
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.upload_skill(
            tenant_id=tenant_id,
            name=package.name,
            display_name=package.display_name,
            description=package.description,
            instructions=package.instructions,
            version=package.version,
            tool_names=package.tool_names,
            resources=package.resources,
            content_hash=package.content_hash,
            metadata=package.metadata,
            created_by=principal.user_id,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(skill)


@router.get(
    "",
    dependencies=[require_permission("agentos:api:skill:read")],
    response_model=list[SkillResponse],
)
async def list_skills(
    request: Request,
    principal: PlatformPrincipal,
    status: str | None = None,
) -> list[SkillResponse]:
    """列出租户下所有 Skill（含平台 Skill）。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    status_filter = SkillStatus(status) if status else None
    skills = await service.list_skills(tenant_id=tenant_id, status=status_filter)
    return [_to_response(s) for s in skills]


@router.get(
    "/{skill_id}",
    dependencies=[require_permission("agentos:api:skill:read")],
    response_model=SkillDetailResponse,
)
async def get_skill(
    skill_id: str, request: Request, principal: PlatformPrincipal
) -> SkillDetailResponse:
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.get_skill(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
    except (NotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="Skill 不存在") from exc
    return _to_detail_response(skill)


@router.get(
    "/{skill_id}/resources",
    dependencies=[require_permission("agentos:api:skill:read")],
    response_model=list[SkillResourceResponse],
)
async def list_skill_resources(
    skill_id: str, request: Request, principal: PlatformPrincipal
) -> list[SkillResourceResponse]:
    """列出 Skill 的资源清单（不含内容）。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        await service.get_skill(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
        resources = await service.list_resources(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
    except (NotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="Skill 不存在") from exc
    return [
        SkillResourceResponse(
            path=r.path, content_hash=r.content_hash, created_at=r.created_at.isoformat()
        )
        for r in resources
    ]


@router.get(
    "/{skill_id}/resources/{path:path}",
    dependencies=[require_permission("agentos:api:skill:read")],
    response_model=dict[str, str],
)
async def read_skill_resource(
    skill_id: str, path: str, request: Request, principal: PlatformPrincipal
) -> dict[str, str]:
    """读取 Skill 的单个资源文件内容；路径穿越在治理层拒绝。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        resource = await service.read_resource(
            skill_id=uuid.UUID(skill_id), path=path, tenant_id=tenant_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="资源不存在") from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"path": resource.path, "content": resource.content}


@router.post(
    "/{skill_id}/approve",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillResponse,
)
async def approve_skill(
    skill_id: str, request: Request, principal: PlatformPrincipal
) -> SkillResponse:
    """审批 Skill（PENDING_REVIEW → ACTIVE）。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.approve_skill(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="Skill 不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    LOGGER.info(
        "Skill 已审批",
        extra={"skill_id": str(skill.id), "tenant_id": tenant_id, "actor": principal.user_id},
    )
    return _to_response(skill)


@router.post(
    "/{skill_id}/install",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillResponse,
)
async def install_skill(
    skill_id: str, request: Request, principal: PlatformPrincipal
) -> SkillResponse:
    """启用 Skill（DRAFT/DISABLED → ACTIVE）；不写任何工具注册。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.install_skill(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="Skill 不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(skill)


@router.post(
    "/{skill_id}/uninstall",
    dependencies=[require_permission("agentos:api:skill:update")],
    response_model=SkillResponse,
)
async def uninstall_skill(
    skill_id: str, request: Request, principal: PlatformPrincipal
) -> SkillResponse:
    """停用 Skill；停用后不可发现、不可加载，可重新启用。"""
    service = _get_service(request)
    tenant_id = _tenant_id(request)
    try:
        skill = await service.uninstall_skill(skill_id=uuid.UUID(skill_id), tenant_id=tenant_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="Skill 不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(skill)
