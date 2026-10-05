"""Session、Task 与 SSE 事件流的 HTTP 路由。

规则：
- 路由只做 DTO 转换和错误映射，所有业务逻辑在 Application 层完成。
- tenant_id 强制取自已认证的 Principal，禁止从请求体接受。
- SSE 连接不持有任何 Task 租约，只读取 EventStore；断线重连通过 Last-Event-ID 游标补发。
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Annotated, AsyncIterator

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.interface.dto import (
    CreateSessionRequest,
    SessionResponse,
    SubmitTaskRequest,
    TaskResponse,
)
from agentos.security.ports import Principal

LOGGER = logging.getLogger(__name__)

router = APIRouter(prefix="/v1", tags=["Session 与 Task"])


# ---------------------------------------------------------------------------
# 认证依赖
# ---------------------------------------------------------------------------


async def get_principal(request: Request) -> Principal:
    from agentos.security.ports import AuthenticationError

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise AuthenticationError("缺少 Authorization: Bearer <token> 请求头")
    token = auth_header[len("Bearer "):]
    verifier = request.app.state.container.token_verifier
    return await verifier.verify(token)


PrincipalDep = Annotated[Principal, Depends(get_principal)]


# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------


def _get_session_svc(request: Request):  # type: ignore[return]
    from agentos.application.session_service import SessionApplicationService

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return SessionApplicationService(uow_factory())


def _get_task_svc(request: Request):  # type: ignore[return]
    from agentos.application.task_service import TaskApplicationService

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return TaskApplicationService(uow_factory())


# ---------------------------------------------------------------------------
# Session 路由
# ---------------------------------------------------------------------------


@router.post(
    "/sessions",
    status_code=201,
    summary="创建 Session",
    description=(
        "为当前租户创建新的通用 Agent Session，初始状态为 `idle`。\n\n"
        "- 请求体直接携带指令、模型和工具配置。\n"
        "- `tenant_id` 由认证令牌自动提取。"
    ),
    response_model=SessionResponse,
)
async def create_session(
    body: CreateSessionRequest,
    principal: PrincipalDep,
    request: Request,
) -> SessionResponse:
    svc = _get_session_svc(request)
    try:
        session = await svc.create_session(
            tenant_id=principal.tenant_id,
            config={
                "instructions": body.instructions,
                "model_config": body.model_config_data,
                "tool_names": body.tool_names,
                "runtime_policy": body.runtime_policy,
            },
            user_id=principal.user_id,
            title=body.title,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return SessionResponse.from_domain(session)


@router.get(
    "/sessions/{session_id}",
    summary="查询 Session",
    description="按 session_id 查询；跨租户访问返回 404。",
    response_model=SessionResponse,
)
async def get_session(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> SessionResponse:
    svc = _get_session_svc(request)
    try:
        session = await svc.get_session(
            tenant_id=principal.tenant_id, session_id=session_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return SessionResponse.from_domain(session)


# ---------------------------------------------------------------------------
# Task 路由
# ---------------------------------------------------------------------------


@router.post(
    "/sessions/{session_id}/tasks",
    status_code=202,
    summary="提交 Task",
    description=(
        "向 Session 提交一条任务消息，立即返回 `pending` 状态的 Task。\n\n"
        "- Session 须处于 `idle` 状态，否则返回 409。\n"
        "- 使用返回的 `task.id` 通过 SSE 接口订阅执行事件。"
    ),
    response_model=TaskResponse,
)
async def submit_task(
    session_id: uuid.UUID,
    body: SubmitTaskRequest,
    principal: PrincipalDep,
    request: Request,
) -> TaskResponse:
    svc = _get_task_svc(request)
    try:
        task = await svc.submit_task(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            input_message=body.input_message,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return TaskResponse.from_domain(task)


@router.get(
    "/sessions/{session_id}/tasks",
    summary="列出 Session 的 Task",
    description="分页列出 Session 下的所有 Task，按 created_at 降序。",
    response_model=list[TaskResponse],
)
async def list_tasks(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    limit: int = 50,
    offset: int = 0,
) -> list[TaskResponse]:
    svc = _get_task_svc(request)
    try:
        tasks = await svc.list_tasks_by_session(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            limit=limit,
            offset=offset,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return [TaskResponse.from_domain(t) for t in tasks]


@router.delete(
    "/sessions/{session_id}/tasks/{task_id}",
    summary="取消 Task",
    description="取消 PENDING / RUNNING / WAITING / PAUSED 状态的 Task；已终态时返回 409。",
    response_model=TaskResponse,
)
async def cancel_task(
    session_id: uuid.UUID,
    task_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> TaskResponse:
    svc = _get_task_svc(request)
    try:
        task = await svc.cancel_task(
            tenant_id=principal.tenant_id, task_id=task_id
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return TaskResponse.from_domain(task)


# ---------------------------------------------------------------------------
# SSE 事件流路由
# ---------------------------------------------------------------------------


async def _event_stream(
    *,
    tenant_id: str,
    session_id: uuid.UUID,
    after_sequence: int | None,
    task_svc: object,
) -> AsyncIterator[str]:
    """生成 SSE 事件流。

    从 EventStore 拉取历史事件补发丢失部分，然后以轮询方式推送增量事件。
    SSE 连接不持有任何 Task 租约；慢客户端仅影响自己的补发进度，不阻塞 Worker。

    轮询间隔 1 秒，步骤六 Worker 实现后可替换为订阅通知推送。
    """
    from agentos.application.task_service import TaskApplicationService

    svc: TaskApplicationService = task_svc  # type: ignore[assignment]
    current_seq = after_sequence

    # 先补发历史事件
    try:
        events = await svc.load_session_events(
            tenant_id=tenant_id,
            session_id=session_id,
            after_sequence=current_seq,
        )
    except NotFoundError:
        yield "event: error\ndata: {\"code\": \"NOT_FOUND\", \"message\": \"Session 不存在\"}\n\n"
        return

    for ev in events:
        if ev.sequence is not None:
            current_seq = ev.sequence
        data = json.dumps(
            {
                "id": str(ev.id),
                "event_type": ev.event_type,
                "session_id": str(ev.session_id),
                "task_id": str(ev.task_id) if ev.task_id else None,
                "sequence": ev.sequence,
                "step_index": ev.step_index,
                "payload": ev.payload,
                "occurred_at": ev.occurred_at.isoformat(),
            },
            ensure_ascii=False,
        )
        yield f"id: {ev.sequence}\nevent: agent_event\ndata: {data}\n\n"

    # 轮询增量事件；客户端断开时 asyncio.CancelledError 自然终止循环
    while True:
        await asyncio.sleep(1)
        try:
            new_events = await svc.load_session_events(
                tenant_id=tenant_id,
                session_id=session_id,
                after_sequence=current_seq,
            )
        except Exception:
            # 查询失败时静默跳过本轮，不断开连接；下一轮继续尝试
            LOGGER.warning(
                "SSE 轮询失败，跳过本轮",
                extra={"session_id": str(session_id), "tenant_id": tenant_id},
            )
            continue

        for ev in new_events:
            if ev.sequence is not None:
                current_seq = ev.sequence
            data = json.dumps(
                {
                    "id": str(ev.id),
                    "event_type": ev.event_type,
                    "session_id": str(ev.session_id),
                    "task_id": str(ev.task_id) if ev.task_id else None,
                    "sequence": ev.sequence,
                    "step_index": ev.step_index,
                    "payload": ev.payload,
                    "occurred_at": ev.occurred_at.isoformat(),
                },
                ensure_ascii=False,
            )
            yield f"id: {ev.sequence}\nevent: agent_event\ndata: {data}\n\n"


@router.get(
    "/sessions/{session_id}/events",
    summary="订阅 Session SSE 事件流",
    description=(
        "以 SSE（Server-Sent Events）格式订阅 Session 的事件流。\n\n"
        "- 使用 `Last-Event-ID` 请求头断线重连，服务端从该 sequence 之后补发。\n"
        "- SSE 连接不持有 Task 租约，慢客户端不影响 Worker 执行。\n"
        "- 每条事件携带 `id`（sequence）供断线重连使用。"
    ),
)
async def stream_session_events(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> StreamingResponse:
    # 从 Last-Event-ID 头提取断线重连游标
    last_event_id_header = request.headers.get("Last-Event-ID")
    after_sequence: int | None = None
    if last_event_id_header:
        try:
            after_sequence = int(last_event_id_header)
        except ValueError:
            pass

    task_svc = _get_task_svc(request)

    return StreamingResponse(
        _event_stream(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            after_sequence=after_sequence,
            task_svc=task_svc,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # 禁用 Nginx 缓冲，保证实时推送
        },
    )
