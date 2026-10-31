"""AgentRun 与 AgentStep 的 HTTP 路由。

规则：
- 路由只做 DTO 转换和错误映射，所有业务逻辑必须在 Application 层（RunApplicationService）完成。
- 每个写操作都从 Principal 取 tenant_id，禁止从请求体接受 tenant_id。
- 认证通过 Depends(get_principal) 注入，禁止在路由内手工解析 Token。
- 路由不直接持有 RunRepository，统一通过容器中的 RunApplicationService 调用。
"""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request

from agentos.application.run_service import RunApplicationService
from agentos.interface.dto import (
    CreateRunRequest,
    CreateStepRequest,
    RunResponse,
    StepResponse,
    UpdateRunStatusRequest,
)
from agentos.security.ports import Principal

router = APIRouter(prefix="/v1", tags=["Agent 运行"])


# ---------------------------------------------------------------------------
# 认证依赖：从 Authorization 头提取并验证 Bearer Token
# ---------------------------------------------------------------------------


async def get_principal(request: Request) -> Principal:
    """从 Authorization: Bearer <token> 提取 Principal。

    认证失败时抛出 AuthenticationError，由全局错误处理器映射为 401。
    """
    from agentos.security.ports import AuthenticationError

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    token = auth_header[len("Bearer "):]
    verifier = request.app.state.container.token_verifier
    principal = await verifier.verify(token)
    # 入口限流 + RLS 配合（见 sessions.py 同名依赖的说明）。
    from agentos.bootstrap.rate_limit_runtime import get_rate_limiter
    from agentos.infrastructure.postgres.tenant_context import bind_tenant
    from agentos.infrastructure.throttling.dependency import enforce
    from agentos.interface.platform_auth import ensure_tenant_active

    enforce(principal, get_rate_limiter())
    await ensure_tenant_active(request, principal.tenant_id)
    bind_tenant(principal.tenant_id)
    return principal


PrincipalDep = Annotated[Principal, Depends(get_principal)]


# ---------------------------------------------------------------------------
# 工具函数：从 app.state 取应用服务，未初始化时返回 503
# ---------------------------------------------------------------------------


def _get_service(request: Request) -> RunApplicationService:
    """从容器获取 RunApplicationService；数据库未就绪时返回 503。

    路由层禁止直接访问 run_repository，统一通过此服务操作。
    """
    service = request.app.state.container.run_service
    if service is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return service


# ---------------------------------------------------------------------------
# Run 路由
# ---------------------------------------------------------------------------


@router.post(
    "/runs",
    status_code=201,
    summary="创建 AgentRun",
    description=(
        "为当前租户创建一次新的 Agent 运行，初始状态为 `pending`。\n\n"
        "- `tenant_id` 由认证令牌自动提取，请求体中不得传入。\n"
        "- 返回已持久化的运行实体，`created_at` 和 `updated_at` 为服务端 UTC 时间。"
    ),
    response_model=RunResponse,
)
async def create_run(
    body: CreateRunRequest,
    principal: PrincipalDep,
    request: Request,
) -> RunResponse:
    """创建 AgentRun，tenant_id 强制取自已认证的 Principal。"""
    svc = _get_service(request)
    run = await svc.create_run(
        tenant_id=principal.tenant_id,
        agent_id=body.agent_id,
        metadata=body.metadata,
    )
    return RunResponse.from_domain(run)


@router.get(
    "/runs/{run_id}",
    summary="查询 AgentRun",
    description=(
        "按 `run_id` 查询指定运行。\n\n"
        "- 跨租户访问时返回 404，不暴露其他租户的资源存在性。"
    ),
    response_model=RunResponse,
)
async def get_run(
    run_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> RunResponse:
    """按 run_id 查询 AgentRun，强制校验 tenant_id。"""
    svc = _get_service(request)
    run = await svc.get_run(tenant_id=principal.tenant_id, run_id=run_id)
    return RunResponse.from_domain(run)


@router.patch(
    "/runs/{run_id}/status",
    summary="更新 AgentRun 状态",
    description=(
        "迁移运行的生命周期状态。\n\n"
        "- 允许迁移：`pending → running`，`running → completed / failed / cancelled`。\n"
        "- 终态（`completed` / `failed` / `cancelled`）不可再次迁移，返回 409。\n"
        "- 跨租户访问返回 404。"
    ),
    response_model=RunResponse,
)
async def update_run_status(
    run_id: uuid.UUID,
    body: UpdateRunStatusRequest,
    principal: PrincipalDep,
    request: Request,
) -> RunResponse:
    """变更 AgentRun 状态；终态保护和租户隔离均在 Application 层完成。"""
    svc = _get_service(request)
    run = await svc.update_run_status(
        tenant_id=principal.tenant_id,
        run_id=run_id,
        new_status=body.status,
    )
    return RunResponse.from_domain(run)


# ---------------------------------------------------------------------------
# Step 路由
# ---------------------------------------------------------------------------


@router.post(
    "/runs/{run_id}/steps",
    status_code=201,
    summary="创建 AgentStep",
    description=(
        "在指定运行下追加一个步骤。\n\n"
        "- 写操作先校验 run 归属于当前租户，跨租户访问返回 404。\n"
        "- 向已处于终态的 run 追加步骤返回 409。\n"
        "- `step_index` 在同一 run 内必须唯一且从 0 递增。"
    ),
    response_model=StepResponse,
)
async def create_step(
    run_id: uuid.UUID,
    body: CreateStepRequest,
    principal: PrincipalDep,
    request: Request,
) -> StepResponse:
    """创建 AgentStep，通过 RunApplicationService 校验父 run 归属和活跃状态。"""
    svc = _get_service(request)
    step = await svc.create_step(
        tenant_id=principal.tenant_id,
        run_id=run_id,
        step_index=body.step_index,
        input_data=body.input_data,
    )
    return StepResponse.from_domain(step)


@router.get(
    "/runs/{run_id}/steps",
    summary="列出 AgentRun 的所有步骤",
    description=(
        "返回指定运行下的全部步骤，按 `step_index` 升序排列。\n\n"
        "- 跨租户访问返回 404。"
    ),
    response_model=list[StepResponse],
)
async def list_steps(
    run_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> list[StepResponse]:
    """列出指定运行的所有步骤，强制 tenant 隔离。"""
    svc = _get_service(request)
    steps = await svc.list_steps(tenant_id=principal.tenant_id, run_id=run_id)
    return [StepResponse.from_domain(s) for s in steps]
