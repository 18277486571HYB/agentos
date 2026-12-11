"""企业级加密沙箱 REST 接口：托管凭证治理与执行审计查询。

安全边界：
- 所有路由均校验租户边界（bound_tenant_id）与 RBAC 权限（agentos:api:sandbox:*）；
- 写入接口接收明文 secret 后立即转交信封加密落库，响应体与日志严禁回显明文或密文；
- 只有凭证的活跃元数据、白名单域名与脱敏执行审计暴露给管理接口。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from agentos.application.sandbox_credential_service import SandboxCredentialService
from agentos.domain.sandbox import (
    MAX_ALLOWED_HOSTS,
    MAX_CREDENTIAL_NAME_CHARS,
    CredentialInjectionMode,
    SandboxExecutionAudit,
    TenantCredential,
)
from agentos.interface.auth_deps import PrincipalDep, bound_tenant_id
from agentos.interface.permission_guard import require_permission

router = APIRouter(prefix="/v1/sandbox", tags=["加密沙箱"])


class UpsertCredentialRequest(BaseModel):
    """创建或轮换沙箱加密凭证请求 DTO（明文仅入不出）。"""

    name: str = Field(..., min_length=1, max_length=MAX_CREDENTIAL_NAME_CHARS)
    secret: str = Field(..., min_length=1, max_length=16_384)
    allowed_hosts: list[str] = Field(..., min_length=1, max_length=MAX_ALLOWED_HOSTS)
    injection_mode: CredentialInjectionMode = Field(default=CredentialInjectionMode.BEARER)
    header_name: str = Field(default="Authorization", max_length=128)
    description: str = Field(default="", max_length=1024)


class CredentialSummaryResponse(BaseModel):
    """凭证安全摘要 DTO（绝不含明文或密文）。"""

    id: uuid.UUID
    tenant_id: str
    name: str
    description: str
    allowed_hosts: list[str]
    injection_mode: str
    header_name: str
    key_version: int
    status: str
    created_by: str
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_domain(cls, item: TenantCredential) -> CredentialSummaryResponse:
        return cls(
            id=item.id,
            tenant_id=item.tenant_id,
            name=item.name,
            description=item.description,
            allowed_hosts=list(item.allowed_hosts),
            injection_mode=item.injection_mode.value,
            header_name=item.header_name,
            key_version=item.key_version,
            status=item.status.value,
            created_by=item.created_by,
            created_at=item.created_at,
            updated_at=item.updated_at,
        )


class CredentialListResponse(BaseModel):
    items: list[CredentialSummaryResponse]
    count: int


class SandboxAuditResponse(BaseModel):
    """单条沙箱执行安全审计记录 DTO。"""

    id: uuid.UUID
    tenant_id: str
    user_id: str | None
    session_id: uuid.UUID | None
    task_id: uuid.UUID | None
    execution_id: uuid.UUID
    runtime_kind: str
    credential_names: list[str]
    egress_hosts: list[str]
    attachment_count: int
    redacted_count: int
    exit_code: int
    timed_out: bool
    shredded: bool
    duration_ms: int
    created_at: datetime

    @classmethod
    def from_domain(cls, item: SandboxExecutionAudit) -> SandboxAuditResponse:
        return cls(
            id=item.id,
            tenant_id=item.tenant_id,
            user_id=item.user_id,
            session_id=item.session_id,
            task_id=item.task_id,
            execution_id=item.execution_id,
            runtime_kind=item.runtime_kind.value,
            credential_names=list(item.credential_names),
            egress_hosts=list(item.egress_hosts),
            attachment_count=item.attachment_count,
            redacted_count=item.redacted_count,
            exit_code=item.exit_code,
            timed_out=item.timed_out,
            shredded=item.shredded,
            duration_ms=item.duration_ms,
            created_at=item.created_at,
        )


class SandboxAuditListResponse(BaseModel):
    items: list[SandboxAuditResponse]
    count: int


def _get_credential_svc(request: Request) -> SandboxCredentialService:
    svc = getattr(request.app.state.container, "sandbox_credential_service", None)
    if svc is None:
        raise HTTPException(status_code=503, detail="加密沙箱凭证服务尚未就绪，请稍后重试")
    assert isinstance(svc, SandboxCredentialService)
    return svc


@router.post(
    "/credentials",
    dependencies=[require_permission("agentos:api:sandbox:update")],
    summary="新增或轮换沙箱加密凭证",
    description=(
        "以 AES-256-GCM 信封加密存储企业外部凭证；明文只进不出，Egress Proxy 按白名单代持注入。"
    ),
    response_model=CredentialSummaryResponse,
    status_code=201,
)
async def upsert_credential(
    body: UpsertCredentialRequest,
    principal: PrincipalDep,
    request: Request,
) -> CredentialSummaryResponse:
    tenant_id = bound_tenant_id(principal)
    saved = await _get_credential_svc(request).upsert_credential(
        tenant_id=tenant_id,
        name=body.name,
        secret=body.secret,
        allowed_hosts=body.allowed_hosts,
        injection_mode=body.injection_mode,
        header_name=body.header_name,
        description=body.description,
        actor=principal.user_id,
    )
    return CredentialSummaryResponse.from_domain(saved)


@router.get(
    "/credentials",
    dependencies=[require_permission("agentos:api:sandbox:read")],
    summary="查询本租户沙箱加密凭证清单",
    response_model=CredentialListResponse,
)
async def list_credentials(
    principal: PrincipalDep,
    request: Request,
    include_revoked: Annotated[bool, Query()] = False,
) -> CredentialListResponse:
    tenant_id = bound_tenant_id(principal)
    items = await _get_credential_svc(request).list_credentials(
        tenant_id=tenant_id,
        include_revoked=include_revoked,
    )
    return CredentialListResponse(
        items=[CredentialSummaryResponse.from_domain(i) for i in items],
        count=len(items),
    )


@router.delete(
    "/credentials/{credential_id}",
    dependencies=[require_permission("agentos:api:sandbox:update")],
    summary="吊销指定沙箱加密凭证",
    status_code=204,
)
async def revoke_credential(
    credential_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> Response:
    tenant_id = bound_tenant_id(principal)
    await _get_credential_svc(request).revoke_credential(
        tenant_id=tenant_id,
        credential_id=credential_id,
    )
    return Response(status_code=204)


@router.get(
    "/audits",
    dependencies=[require_permission("agentos:api:sandbox:read")],
    summary="查询本租户沙箱执行安全审计",
    response_model=SandboxAuditListResponse,
)
async def list_sandbox_audits(
    principal: PrincipalDep,
    request: Request,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SandboxAuditListResponse:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    tenant_id = bound_tenant_id(principal)
    async with uow_factory() as uow:
        items = await uow.sandbox_audits.list_by_tenant(tenant_id, limit=limit, offset=offset)
    return SandboxAuditListResponse(
        items=[SandboxAuditResponse.from_domain(i) for i in items],
        count=len(items),
    )
