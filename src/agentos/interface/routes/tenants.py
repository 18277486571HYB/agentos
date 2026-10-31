"""租户管理（平台控制面）HTTP 路由。

路由：
  GET    /v1/tenants                  列出全部租户
  POST   /v1/tenants                  创建租户（配置模板时经 provisioner 建库）
  GET    /v1/tenants/{id}             查询单个租户
  POST   /v1/tenants/{id}/suspend     暂停租户
  POST   /v1/tenants/{id}/reactivate  恢复租户
  DELETE /v1/tenants/{id}             软删除租户

关键组装约束：tenants 注册表在**控制库**（主池），而这些路由运行在
X-AgentOS-Tenant 请求作用域下——若走容器默认 uow_factory（pool_for_current
按租户头路由到租户库），将查不到 tenants 表数据。因此本路由从容器
control_uow_factory（固定主池）构造 UoW。

规则：
- 仅平台管理员可访问（require_platform_principal）。
- 响应绝不包含 dsn 等敏感连接信息。
- 业务逻辑在 TenantManager（application 层），路由只做 DTO 转换与错误映射。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any, cast

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from agentos.application.tenant_manager import TenantManager
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.tenant import Tenant, TenantAlreadyDeletedError
from agentos.interface.platform_auth import require_platform_principal
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1/tenants", tags=["租户管理"])


PlatformPrincipalDep = Annotated[Principal, Depends(require_platform_principal)]


# ---------------------------------------------------------------------------
# DTO
# ---------------------------------------------------------------------------


class CreateTenantRequest(BaseModel):
    """创建租户的请求体。

    slug 同时是多库模式下的路由键（tenant_directory 白名单），非法字符集
    在入口即拒绝（422），避免 provisioner 深处才失败。
    """

    slug: str = Field(
        ...,
        min_length=1,
        max_length=64,
        pattern=r"^[A-Za-z0-9_-]+$",
        description="租户短标识，全局唯一；仅限字母、数字、连字符、下划线，1~64 字符",
    )
    name: str = Field(..., min_length=1, max_length=256, description="租户显示名称")


class _TenantResponse(BaseModel):
    """租户对外视图：绝不包含 dsn 等敏感连接信息。"""

    id: uuid.UUID = Field(..., description="租户唯一标识")
    slug: str = Field(..., description="租户短标识")
    name: str = Field(..., description="租户显示名称")
    status: str = Field(..., description="租户状态：active / suspended / deleted")
    created_at: datetime = Field(..., description="创建时间（UTC）")
    updated_at: datetime = Field(..., description="最后更新时间（UTC）")


def _to_response(tenant: Tenant) -> _TenantResponse:
    return _TenantResponse(
        id=tenant.id,
        slug=tenant.slug,
        name=tenant.name,
        status=tenant.status.value,
        created_at=tenant.created_at,
        updated_at=tenant.updated_at,
    )


# ---------------------------------------------------------------------------
# 服务获取
# ---------------------------------------------------------------------------


def _get_manager(request: Request) -> TenantManager:
    """从容器获取 TenantManager；未就绪（无数据库）时返回 503。

    TenantManager 使用 control_uow_factory（固定主池/控制库），
    与请求租户头路由无关，保证 tenants 注册表可达。
    """
    manager = getattr(request.app.state.container, "tenant_manager", None)
    if manager is None:
        raise HTTPException(status_code=503, detail="租户管理服务尚未就绪，请稍后重试")
    return cast(TenantManager, manager)


def _parse_tenant_id(raw: str) -> uuid.UUID:
    try:
        return uuid.UUID(raw)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


@router.get(
    "",
    summary="列出全部租户",
    description="平台管理员专用。按 created_at 降序返回全部租户；不含 DSN。",
    response_model=list[_TenantResponse],
)
async def list_tenants(
    principal: PlatformPrincipalDep,
    request: Request,
) -> list[_TenantResponse]:
    manager = _get_manager(request)
    tenants = await manager.list_tenants()
    return [_to_response(t) for t in tenants]


@router.post(
    "",
    status_code=201,
    summary="创建租户",
    description=(
        "平台管理员专用。slug 全局唯一，冲突返回 409。\n\n"
        "- 配置了租户分库模板（AGENTOS_TENANT_DATABASE_URL_TEMPLATE）时："
        "先经 TenantProvisioner 建库并初始化 schema，再把 DSN 写入注册表；"
        "供给失败则中止，不留半成品注册行。\n"
        "- 未配置模板（单库模式）时：仅写注册表，dsn 为空。"
    ),
    response_model=_TenantResponse,
)
async def create_tenant(
    body: CreateTenantRequest,
    principal: PlatformPrincipalDep,
    request: Request,
) -> _TenantResponse:
    manager = _get_manager(request)
    try:
        tenant = await manager.create_tenant(slug=body.slug, name=body.name)
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(tenant)


@router.get(
    "/{tenant_id}",
    summary="查询单个租户",
    description="平台管理员专用。按 UUID 查询；不存在返回 404；不含 DSN。",
    response_model=_TenantResponse,
)
async def get_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
) -> _TenantResponse:
    manager = _get_manager(request)
    try:
        tenant = await manager.get_tenant(tenant_id=_parse_tenant_id(tenant_id))
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    return _to_response(tenant)


@router.post(
    "/{tenant_id}/suspend",
    summary="暂停租户",
    description="平台管理员专用。active → suspended；暂停期间 API 调用被拒绝。",
    response_model=_TenantResponse,
)
async def suspend_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
) -> _TenantResponse:
    manager = _get_manager(request)
    try:
        tenant = await manager.suspend_tenant(tenant_id=_parse_tenant_id(tenant_id))
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    except TenantAlreadyDeletedError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(tenant)


@router.post(
    "/{tenant_id}/reactivate",
    summary="恢复租户",
    description="平台管理员专用。suspended → active；非 suspended 状态返回 409。",
    response_model=_TenantResponse,
)
async def reactivate_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
) -> _TenantResponse:
    manager = _get_manager(request)
    try:
        tenant = await manager.reactivate_tenant(tenant_id=_parse_tenant_id(tenant_id))
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(tenant)


@router.delete(
    "/{tenant_id}",
    summary="软删除租户",
    description=(
        "平台管理员专用。状态迁移到 deleted（软删除终态，数据保留供审计，不可恢复）；"
        "已 deleted 再次删除返回 409。"
    ),
    response_model=_TenantResponse,
)
async def delete_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
) -> _TenantResponse:
    manager = _get_manager(request)
    try:
        tenant = await manager.delete_tenant(tenant_id=_parse_tenant_id(tenant_id))
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    except TenantAlreadyDeletedError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return _to_response(tenant)


@router.get(
    "/{tenant_id}/export",
    summary="导出租户数据",
    description=(
        "平台管理员专用，只读。返回该租户的会话、任务、产物、审批、工具授权、"
        "设置与事件。事件数量受服务端上限约束，超出时 `events_truncated=true` "
        "且 `events_limit` 给出上限——不会假装返回了全集。"
    ),
)
async def export_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
) -> dict[str, Any]:
    manager = _get_manager(request)
    try:
        return await manager.export_tenant(tenant_id=_parse_tenant_id(tenant_id))
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.delete(
    "/{tenant_id}/purge",
    summary="永久删除租户",
    description=(
        "平台管理员专用，**不可恢复**。前置条件：租户必须已软删除（deleted），"
        "且查询参数 `confirm` 必须等于该租户的 slug。"
        "配置了分库模板时删除租户专属库，然后删除注册行；"
        "未配置时只删注册行，响应中 `database_dropped=false` 明确说明库仍存在。"
    ),
)
async def purge_tenant(
    tenant_id: str,
    principal: PlatformPrincipalDep,
    request: Request,
    confirm: str = Query(..., description="确认串，必须与租户 slug 完全一致"),
) -> dict[str, Any]:
    manager = _get_manager(request)
    try:
        return await manager.purge_tenant(
            tenant_id=_parse_tenant_id(tenant_id), confirm_slug=confirm
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail="租户不存在") from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
