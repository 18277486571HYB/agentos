"""跨会话长期记忆治理 HTTP 路由。

规则：
- 路由只做 DTO 校验、鉴权边界控制与调用 MemoryApplicationService；
- tenant_id 通过 bound_tenant_id(principal) 获取（支持平台管理员通过 X-AgentOS-Tenant 切换）；
- 普通用户仅可写入与删除自己的 user 级记忆；写/删 tenant 级共享记忆需平台管理员权限。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from agentos.application.memory_service import MemoryApplicationService
from agentos.domain.errors import ForbiddenError
from agentos.domain.memory import (
    MAX_MEMORY_CONTENT_CHARS,
    MAX_MEMORY_KEY_CHARS,
    MAX_MEMORY_TAGS,
    LongTermMemory,
    MemoryCategory,
    MemoryScope,
)
from agentos.interface.auth_deps import PrincipalDep, bound_tenant_id
from agentos.interface.permission_guard import require_permission
from agentos.interface.platform_auth import is_platform_admin

router = APIRouter(prefix="/v1", tags=["长期记忆"])


class CreateMemoryRequest(BaseModel):
    """创建或幂等更新长期记忆的请求 DTO。"""

    content: str = Field(..., min_length=1, max_length=MAX_MEMORY_CONTENT_CHARS)
    scope: MemoryScope = Field(default=MemoryScope.USER)
    user_id: str | None = Field(default=None, max_length=256)
    category: MemoryCategory = Field(default=MemoryCategory.GENERAL)
    memory_key: str | None = Field(default=None, max_length=MAX_MEMORY_KEY_CHARS)
    tags: list[str] = Field(default_factory=list, max_length=MAX_MEMORY_TAGS)
    importance: int = Field(default=3, ge=1, le=5)
    source_session_id: uuid.UUID | None = None


class MemoryResponse(BaseModel):
    """单条长期记忆响应 DTO。"""

    id: uuid.UUID
    tenant_id: str
    scope: str
    user_id: str
    category: str
    memory_key: str | None
    content: str
    tags: list[str]
    importance: int
    source_session_id: uuid.UUID | None
    created_at: datetime
    updated_at: datetime
    last_accessed_at: datetime | None

    @classmethod
    def from_domain(cls, memory: LongTermMemory) -> MemoryResponse:
        return cls(
            id=memory.id,
            tenant_id=memory.tenant_id,
            scope=memory.scope.value,
            user_id=memory.user_id,
            category=memory.category.value,
            memory_key=memory.memory_key,
            content=memory.content,
            tags=list(memory.tags),
            importance=memory.importance,
            source_session_id=memory.source_session_id,
            created_at=memory.created_at,
            updated_at=memory.updated_at,
            last_accessed_at=memory.last_accessed_at,
        )


class MemoryListResponse(BaseModel):
    """长期记忆列表响应 DTO。"""

    items: list[MemoryResponse]
    count: int


def _get_memory_svc(request: Request) -> MemoryApplicationService:
    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return MemoryApplicationService(uow_factory)


@router.get(
    "/memories",
    dependencies=[require_permission("agentos:api:memory:read")],
    summary="查询跨会话长期记忆",
    description="按租户及当前用户查询长期记忆（普通用户仅可见本人与租户共享记忆）。",
    response_model=MemoryListResponse,
)
async def list_memories(
    principal: PrincipalDep,
    request: Request,
    query: Annotated[str, Query(max_length=256)] = "",
    scope: MemoryScope | None = None,
    category: MemoryCategory | None = None,
    user_id: Annotated[str | None, Query(max_length=256)] = None,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> MemoryListResponse:
    tenant_id = bound_tenant_id(principal)
    admin = is_platform_admin(principal)
    if admin:
        effective_user_id = (
            user_id.strip() if isinstance(user_id, str) and user_id.strip() else None
        )
    else:
        if user_id and user_id.strip() != principal.user_id:
            raise ForbiddenError("普通用户只能查询自己的长期记忆")
        effective_user_id = principal.user_id

    items = await _get_memory_svc(request).search_memories(
        tenant_id=tenant_id,
        user_id=effective_user_id,
        scope=scope,
        category=category,
        query=query,
        limit=limit,
        offset=offset,
        record_access=False,
    )
    return MemoryListResponse(
        items=[MemoryResponse.from_domain(item) for item in items],
        count=len(items),
    )


@router.post(
    "/memories",
    dependencies=[require_permission("agentos:api:memory:write")],
    summary="写入或更新跨会话长期记忆",
    description="支持指定 memory_key 幂等覆盖；普通用户仅可写入本人 user 级记忆。",
    response_model=MemoryResponse,
    status_code=201,
)
async def save_memory(
    body: CreateMemoryRequest,
    principal: PrincipalDep,
    request: Request,
) -> MemoryResponse:
    tenant_id = bound_tenant_id(principal)
    admin = is_platform_admin(principal)
    if body.scope is MemoryScope.TENANT and not admin:
        raise ForbiddenError("仅平台管理员可写入租户共享记忆")
    if body.scope is MemoryScope.USER:
        target_user = (
            body.user_id.strip()
            if admin and body.user_id and body.user_id.strip()
            else principal.user_id
        )
        if not admin and body.user_id and body.user_id.strip() != principal.user_id:
            raise ForbiddenError("普通用户不能替其他用户写入长期记忆")
    else:
        target_user = ""

    saved = await _get_memory_svc(request).save_memory(
        tenant_id=tenant_id,
        scope=body.scope,
        user_id=target_user,
        category=body.category,
        memory_key=body.memory_key,
        content=body.content,
        tags=body.tags,
        importance=body.importance,
        source_session_id=body.source_session_id,
    )
    return MemoryResponse.from_domain(saved)


@router.delete(
    "/memories/{memory_id}",
    dependencies=[require_permission("agentos:api:memory:write")],
    summary="软删除长期记忆",
    description="普通用户仅可删除本人 user 级记忆，平台管理员可删除租户内任意记忆。",
    status_code=204,
)
async def delete_memory(
    memory_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> Response:
    tenant_id = bound_tenant_id(principal)
    admin = is_platform_admin(principal)
    await _get_memory_svc(request).delete_memory(
        tenant_id=tenant_id,
        actor_user_id=principal.user_id,
        memory_id=memory_id,
        is_admin=admin,
    )
    return Response(status_code=204)
