"""Agent 与 AgentVersion 的 HTTP 路由。

规则：
- 路由只做 DTO 转换和错误映射，所有业务逻辑在 Application 层完成。
- tenant_id 强制取自已认证的 Principal，禁止从请求体接受。
- 路由不直接持有 Repository，统一通过容器中的 AgentApplicationService 调用。
"""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from agentos.domain.agent import AgentStatus
from agentos.domain.agent import AgentAlreadyArchivedError
from agentos.domain.errors import ConflictError, NotFoundError
from agentos.interface.dto import (
    AgentResponse,
    AgentVersionResponse,
    CreateAgentRequest,
    CreateAgentVersionRequest,
    EffectiveAgentConfigResponse,
    UpdateAgentStatusRequest,
    VersionValidationResponse,
)
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1", tags=["Agent 管理"])


# ---------------------------------------------------------------------------
# 认证依赖（复用与 runs.py 相同的模式）
# ---------------------------------------------------------------------------


async def get_principal(request: Request) -> Principal:
    """从 Authorization: Bearer <token> 提取 Principal。"""
    from agentos.security.ports import AuthenticationError

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    token = auth_header[len("Bearer "):]
    verifier = request.app.state.container.token_verifier
    return await verifier.verify(token)


PrincipalDep = Annotated[Principal, Depends(get_principal)]


# ---------------------------------------------------------------------------
# 工具函数：从容器取应用服务
# ---------------------------------------------------------------------------


def _get_agent_service(request: Request):  # type: ignore[return]
    """从容器获取 AgentApplicationService；数据库未就绪时返回 503。"""
    from agentos.application.agent_service import AgentApplicationService

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return AgentApplicationService(uow_factory())


# ---------------------------------------------------------------------------
# Agent 路由
# ---------------------------------------------------------------------------


@router.post(
    "/agents",
    status_code=201,
    summary="创建 Agent",
    description="在当前租户下创建 DRAFT 状态的新 Agent；同租户 slug 冲突时返回 409。",
    response_model=AgentResponse,
)
async def create_agent(
    body: CreateAgentRequest,
    principal: PrincipalDep,
    request: Request,
) -> AgentResponse:
    svc = _get_agent_service(request)
    try:
        agent = await svc.create_agent(
            tenant_id=principal.tenant_id,
            name=body.name,
            slug=body.slug,
            description=body.description,
            default_for=body.default_for,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return AgentResponse.from_domain(agent)


@router.get(
    "/agents",
    summary="列出 Agent",
    description="列出当前租户下的所有 Agent，可按状态过滤，按 created_at 降序。",
    response_model=list[AgentResponse],
)
async def list_agents(
    principal: PrincipalDep,
    request: Request,
    status: AgentStatus | None = Query(None, description="状态过滤：draft / active / archived"),
    default_for: str | None = Query(None, description="默认用途过滤，例如 playground"),
) -> list[AgentResponse]:
    svc = _get_agent_service(request)
    agents = await svc.list_agents(
        tenant_id=principal.tenant_id, status=status, default_for=default_for
    )
    return [AgentResponse.from_domain(a) for a in agents]


@router.get(
    "/agents/{agent_id}",
    summary="查询 Agent",
    description="按 agent_id 查询；跨租户访问返回 404。",
    response_model=AgentResponse,
)
async def get_agent(
    agent_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> AgentResponse:
    svc = _get_agent_service(request)
    try:
        agent = await svc.get_agent(tenant_id=principal.tenant_id, agent_id=agent_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return AgentResponse.from_domain(agent)


@router.patch(
    "/agents/{agent_id}/status",
    summary="更新 Agent 状态",
    description=(
        "迁移 Agent 状态。\n\n"
        "- draft → active：允许。\n"
        "- active → archived：允许，归档为终态，不可恢复。\n"
        "- 已归档时返回 409。"
    ),
    response_model=AgentResponse,
)
async def update_agent_status(
    agent_id: uuid.UUID,
    body: UpdateAgentStatusRequest,
    principal: PrincipalDep,
    request: Request,
) -> AgentResponse:
    svc = _get_agent_service(request)
    try:
        agent = await svc.update_agent_status(
            tenant_id=principal.tenant_id,
            agent_id=agent_id,
            status=body.status,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (AgentAlreadyArchivedError, ConflictError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return AgentResponse.from_domain(agent)


# ---------------------------------------------------------------------------
# AgentVersion 路由
# ---------------------------------------------------------------------------


@router.post(
    "/agents/{agent_id}/versions",
    status_code=201,
    summary="创建 AgentVersion",
    description="在指定 Agent 下创建未发布版本；Agent 须未归档。",
    response_model=AgentVersionResponse,
)
async def create_version(
    agent_id: uuid.UUID,
    body: CreateAgentVersionRequest,
    principal: PrincipalDep,
    request: Request,
) -> AgentVersionResponse:
    svc = _get_agent_service(request)
    try:
        version = await svc.create_version(
            tenant_id=principal.tenant_id,
            agent_id=agent_id,
            instructions=body.instructions,
            model_config=body.model_config_data,
            tool_names=body.tool_names,
            skill_names=body.skill_names,
            permission_policy=body.permission_policy,
            memory_config=body.memory_config,
            runtime_policy=body.runtime_policy,
            input_schema=body.input_schema,
            output_schema=body.output_schema,
            metadata=body.metadata,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return AgentVersionResponse.from_domain(version)


@router.get(
    "/agents/{agent_id}/versions",
    summary="列出 AgentVersion",
    description="列出指定 Agent 的所有版本，按 version_number 升序。",
    response_model=list[AgentVersionResponse],
)
async def list_versions(
    agent_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> list[AgentVersionResponse]:
    svc = _get_agent_service(request)
    try:
        versions = await svc.list_versions(
            tenant_id=principal.tenant_id, agent_id=agent_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return [AgentVersionResponse.from_domain(v) for v in versions]


@router.post(
    "/agents/{agent_id}/versions/{version_id}/publish",
    summary="发布 AgentVersion",
    description="将指定版本标记为已发布，配置锁定；已发布时返回 409。",
    response_model=AgentVersionResponse,
)
async def publish_version(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> AgentVersionResponse:
    svc = _get_agent_service(request)
    try:
        version = await svc.publish_version(
            tenant_id=principal.tenant_id,
            agent_id=agent_id,
            version_id=version_id,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return AgentVersionResponse.from_domain(version)


@router.post(
    "/agents/{agent_id}/versions/{version_id}/validate",
    summary="校验 AgentVersion",
    response_model=VersionValidationResponse,
)
async def validate_version(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> VersionValidationResponse:
    svc = _get_agent_service(request)
    try:
        version = await svc.get_version(tenant_id=principal.tenant_id, version_id=version_id)
        if version.agent_id != agent_id:
            raise NotFoundError("AgentVersion", str(version_id))
        version, errors = await svc.validate_version(
            tenant_id=principal.tenant_id, version_id=version_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return VersionValidationResponse(
        valid=not errors, errors=errors, version=AgentVersionResponse.from_domain(version)
    )


@router.get(
    "/agents/{agent_id}/versions/{version_id}/effective-config",
    summary="获取 AgentVersion 最终生效配置",
    response_model=EffectiveAgentConfigResponse,
)
async def get_effective_config(
    agent_id: uuid.UUID,
    version_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> EffectiveAgentConfigResponse:
    svc = _get_agent_service(request)
    try:
        config = await svc.effective_config(
            tenant_id=principal.tenant_id, agent_id=agent_id, version_id=version_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return EffectiveAgentConfigResponse.model_validate(config)
