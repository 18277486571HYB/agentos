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
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Annotated, Any, cast

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile
from fastapi.responses import StreamingResponse

from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.errors import (
    ConflictError,
    InvalidArgumentError,
    NotFoundError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.ports_settings import SettingsResolver, SettingsSnapshot
from agentos.interface.auth_deps import PrincipalDep
from agentos.interface.dto import (
    CreateSessionRequest,
    SessionResponse,
    TaskResponse,
    UpdateSessionConfigRequest,
)
from agentos.interface.permission_guard import require_permission
from agentos.interface.platform_auth import is_platform_admin

LOGGER = logging.getLogger(__name__)

if TYPE_CHECKING:
    from agentos.application.session_service import SessionApplicationService
    from agentos.application.task_service import TaskApplicationService

router = APIRouter(prefix="/v1", tags=["Session 与 Task"])


async def require_visible_session(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> None:
    """会话级数据权限：不可见时按 404 拒绝，避免通过 id 探测他人会话。"""
    container = request.app.state.container
    uow_factory = container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    from agentos.application.session_access_policy import SessionAccessPolicy

    try:
        await SessionAccessPolicy(
            uow_factory,
            cache=getattr(container, "authorization_cache", None),
        ).require_visible(
            tenant_id=principal.tenant_id,
            user_id=principal.user_id,
            session_id=session_id,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------


def _get_session_svc(request: Request) -> SessionApplicationService:
    from agentos.application.session_service import SessionApplicationService

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return SessionApplicationService(uow_factory())


def _get_task_svc(request: Request) -> TaskApplicationService:
    from agentos.application.task_service import TaskApplicationService

    uow_factory = request.app.state.container.uow_factory
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    return TaskApplicationService(uow_factory())


async def _ensure_quota(request: Request, tenant_id: str) -> None:
    """提交任务前检查租户配额（token / 工具调用 / 在途任务）。

    配额未配置（0）时不限制；超限时返回 429 + Retry-After，而不是让任务
    进入队列后才在 Worker 侧失败——那样用户已经等了一轮。
    """
    from agentos.application.quota_service import QuotaExceededError

    quota_service = getattr(request.app.state.container, "quota_service", None)
    if quota_service is None:
        return
    try:
        await quota_service.ensure_within_quota(tenant_id=tenant_id)
    except QuotaExceededError as exc:
        raise HTTPException(
            status_code=429,
            detail=exc.reason,
            headers={"Retry-After": str(exc.retry_after_seconds)},
        ) from exc


# 附件随任务内联传递，不落盘；是否接受某类型/大小由本租户的 Settings 决定，
# 而 Settings 的值域上界是代码内 Catalog。路由只做准入校验，不存储。

# multipart 边界、字段名与头部带来的额外字节；用于 Content-Length 粗筛时留出余量。
_MULTIPART_OVERHEAD_BYTES = 64 * 1024


def _attachment_extension(name: str) -> str:
    cleaned = (name or "").strip().lower()
    if "." not in cleaned:
        return ""
    return cleaned.rsplit(".", 1)[1]


def _describe_allowed(extensions: frozenset[str]) -> str:
    """把允许的扩展名整理成可读文案（排序后以「、」连接）。"""
    return "、".join(sorted(extensions)) if extensions else "（无）"


async def _build_inline_attachments(
    request: Request,
    tenant_id: str,
    files: list[UploadFile] | None,
) -> list[InlineAttachment]:
    """读取 multipart 文件并构造内联附件；逐文件校验扩展名与大小。

    准入依据是本租户解析后的设置：扩展名须在其 allowed_extensions 内，且文件
    不超过其 max_bytes。请求体整体大小在读取前用 Content-Length 预估，避免先
    把超大文件读进内存再判超限（OOM 风险）。
    """
    if not files:
        return []
    resolver = cast(
        SettingsResolver | None,
        getattr(request.app.state.container, "settings_resolver", None),
    )
    settings: SettingsSnapshot = (
        await resolver.resolve(tenant_id) if resolver is not None else _fallback_settings(request)
    )
    max_bytes = settings.max_bytes
    allowed = settings.allowed_extensions

    # 读取前先按 Content-Length 粗筛：单请求体超过「上限 + 余量」直接拒绝。
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared = int(content_length)
        except ValueError:
            declared = 0
        if declared > max_bytes + _MULTIPART_OVERHEAD_BYTES:
            raise InvalidArgumentError(
                f"请求体过大（约 {declared} 字节），单文件上限为 {max_bytes} 字节"
            )

    attachments: list[InlineAttachment] = []
    for file in files:
        display_name = file.filename or "attachment.bin"
        # UploadFile.size 由 Starlette 在解析时给出；先据此拒绝，避免整块读入内存。
        declared_size = getattr(file, "size", None)
        if isinstance(declared_size, int) and declared_size > max_bytes:
            raise InvalidArgumentError(f"文件 {display_name} 超过大小上限（{max_bytes} 字节）")
        content = await file.read(max_bytes + 1)
        if not content:
            raise InvalidArgumentError(f"文件 {display_name} 为空")
        if len(content) > max_bytes:
            raise InvalidArgumentError(f"文件 {display_name} 超过大小上限（{max_bytes} 字节）")
        extension = _attachment_extension(display_name)
        if extension not in allowed:
            raise InvalidArgumentError(
                f"文件 {display_name} 类型不支持；当前允许的扩展名：{_describe_allowed(allowed)}"
            )
        attachments.append(
            InlineAttachment(
                attachment_id=uuid.uuid4().hex,
                display_name=display_name,
                extension=extension,
                content=content,
            )
        )
    return attachments


def _fallback_settings(request: Request) -> SettingsSnapshot:
    """设置系统未就绪时的兜底：优先用容器注入的文件默认（来自 .env）。

    容器在启动阶段注入 settings_defaults；缺失时回落到代码默认（Catalog 全集、
    20 MiB、开启原生图片）。这样数据库数据丢失也能由文件层兜底。
    """
    container = request.app.state.container
    defaults = getattr(container, "settings_defaults", None)
    if defaults is not None:
        return cast(SettingsSnapshot, defaults)
    from agentos.application.settings_registry import (
        DEFAULT_ATTACHMENT_MAX_BYTES,
        SettingsDefaults,
    )

    return SettingsDefaults(
        max_bytes=DEFAULT_ATTACHMENT_MAX_BYTES,
        allowed_extensions=None,
        native_images_enabled=True,
    ).snapshot(DEFAULT_CATALOG)


# ---------------------------------------------------------------------------
# Session 路由
# ---------------------------------------------------------------------------


@router.post(
    "/sessions",
    dependencies=[require_permission("agentos:api:session:create")],
    status_code=201,
    summary="创建 Session",
    description=(
        "为当前租户创建新的通用 Agent Session，初始状态为 `idle`。\n\n"
        "- `tool_names` 省略或为 `null` 时自动按当前用户权限挂载全部可用工具；"
        "传入具体列表时按权限自动求交集，传 `[]` 表示纯对话不挂工具。\n"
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
    # 平台管理员机器令牌（Console 调试通道）不归属人类用户授权快照，跳过部门/角色范围校验。
    bypass_tool_scope = principal.is_machine and is_platform_admin(principal)
    try:
        create_cfg: dict[str, Any] = {
            "instructions": body.instructions,
            "model_config": body.model_config_data,
            "tool_names": body.tool_names,
            "skill_names": body.skill_names,
            "runtime_policy": body.runtime_policy,
        }
        if body.hooks is not None:
            create_cfg["hooks"] = body.hooks
        session = await svc.create_session(
            tenant_id=principal.tenant_id,
            config=create_cfg,
            user_id=principal.user_id,
            title=body.title,
            bypass_tool_scope=bypass_tool_scope,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return SessionResponse.from_domain(session)


@router.get(
    "/sessions/{session_id}",
    dependencies=[Depends(require_visible_session), require_permission("agentos:api:session:read")],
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
        session = await svc.get_session(tenant_id=principal.tenant_id, session_id=session_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return SessionResponse.from_domain(session)


@router.patch(
    "/sessions/{session_id}/config",
    dependencies=[
        Depends(require_visible_session),
        require_permission("agentos:api:session:update"),
    ],
    summary="更新 Session 运行配置",
    description=(
        "更新 Session 的指令、模型、工具与运行策略；标题与历史消息保持不变。"
        "`tool_names` 省略或为 `null` 时按当前用户权限挂载全部可用工具，"
        "传入列表时自动求权限交集。仅 IDLE 状态允许更新，RUNNING/WAITING 期间返回 409。"
    ),
    response_model=SessionResponse,
)
async def update_session_config(
    session_id: uuid.UUID,
    body: UpdateSessionConfigRequest,
    principal: PrincipalDep,
    request: Request,
) -> SessionResponse:
    svc = _get_session_svc(request)
    bypass_tool_scope = principal.is_machine and is_platform_admin(principal)
    try:
        update_cfg: dict[str, Any] = {
            "instructions": body.instructions,
            "model_config": body.model_config_data,
            "tool_names": body.tool_names,
            "skill_names": body.skill_names,
            "runtime_policy": body.runtime_policy,
        }
        if body.hooks is not None:
            update_cfg["hooks"] = body.hooks
        session = await svc.update_session_config(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            config=update_cfg,
            user_id=principal.user_id,
            bypass_tool_scope=bypass_tool_scope,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return SessionResponse.from_domain(session)


# ---------------------------------------------------------------------------
# Task 路由
# ---------------------------------------------------------------------------


@router.post(
    "/sessions/{session_id}/tasks",
    dependencies=[Depends(require_visible_session), require_permission("agentos:api:task:create")],
    status_code=202,
    summary="提交 Task",
    description=(
        "向 Session 提交一条任务消息（multipart/form-data），立即返回 `pending` 状态的 Task。\n\n"
        "- `input_message`：文本消息（可选，与文件至少提供其一）。\n"
        "- `files`：可重复的文件字段，支持文档（docx / doc / pdf / txt / md）"
        "与图片（png / jpg / jpeg / gif / webp）。图片随消息原生发送，文档由模型调用工具读取。\n"
        "- 附件随任务内联传递，不在服务端存储；执行结束即释放。\n"
        "- Session 须处于 `idle` 状态，否则返回 409。\n"
        "- 使用返回的 `task.id` 通过 SSE 接口订阅执行事件。"
    ),
    response_model=TaskResponse,
)
async def submit_task(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    input_message: Annotated[str, Form(description="用户输入消息内容")] = "",
    files: Annotated[
        list[UploadFile] | None, File(description="随任务提交的文档文件，可多个")
    ] = None,
) -> TaskResponse:
    svc = _get_task_svc(request)
    text = (input_message or "").strip()
    await _ensure_quota(request, principal.tenant_id)
    try:
        attachments = await _build_inline_attachments(request, principal.tenant_id, files)
        if not text and not attachments:
            raise InvalidArgumentError("input_message 与文件不能同时为空")
        task = await svc.submit_task(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            input_message=text or "请分析这些文档",
            attachments=attachments,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvalidArgumentError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return TaskResponse.from_domain(task)


@router.get(
    "/sessions/{session_id}/tasks",
    dependencies=[Depends(require_visible_session), require_permission("agentos:api:task:read")],
    summary="列出 Session 的 Task",
    description="分页列出 Session 下的所有 Task，按 created_at 降序。",
    response_model=list[TaskResponse],
)
async def list_tasks(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    limit: Annotated[int, Query(ge=1, le=200, description="每页条数，上限 200")] = 50,
    offset: Annotated[int, Query(ge=0, description="偏移量")] = 0,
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
    dependencies=[Depends(require_visible_session), require_permission("agentos:api:task:delete")],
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
        task = await svc.cancel_task(tenant_id=principal.tenant_id, task_id=task_id)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return TaskResponse.from_domain(task)


# ---------------------------------------------------------------------------
# SSE 事件流路由
# ---------------------------------------------------------------------------


def _event_payload(event: Any) -> dict[str, Any]:
    """事件的 JSON 投影；SSE 帧与历史查询共用，保证两条路径字段一致。"""
    return {
        "id": str(event.id),
        "event_type": event.event_type,
        "session_id": str(event.session_id),
        "task_id": str(event.task_id) if event.task_id else None,
        "sequence": event.sequence,
        "step_index": event.step_index,
        "payload": event.payload,
        "occurred_at": event.occurred_at.isoformat(),
    }


async def _event_stream(
    *,
    tenant_id: str,
    session_id: uuid.UUID,
    after_sequence: int | None,
    task_svc: object,
    stream_subscriber: object | None,
) -> AsyncIterator[str]:
    """Generate replayable EventStore frames and best-effort live delta frames."""
    from agentos.application.ports.token_stream import TokenStreamSubscriber

    svc: TaskApplicationService = task_svc  # type: ignore[assignment]
    current_seq = after_sequence

    def event_frame(event: Any) -> str:
        data = json.dumps(_event_payload(event), ensure_ascii=False)
        return f"id: {event.sequence}\nevent: agent_event\ndata: {data}\n\n"

    def delta_frame(frame: dict[str, Any]) -> str:
        return f"event: delta\ndata: {json.dumps(frame, ensure_ascii=False)}\n\n"

    try:
        events = await svc.load_session_events(
            tenant_id=tenant_id,
            session_id=session_id,
            after_sequence=current_seq,
        )
    except NotFoundError:
        yield 'event: error\ndata: {"code": "NOT_FOUND", "message": "Session 不存在"}\n\n'
        return

    for event in events:
        if event.sequence is not None:
            current_seq = event.sequence
        yield event_frame(event)

    subscriber = cast(TokenStreamSubscriber | None, stream_subscriber)
    if subscriber is None:
        # 没有 Redis delta 订阅时只能轮询：同样要有心跳，否则安静的事件流
        # 对代理和浏览器就是一条永不响应的连接。
        fallback_loop = asyncio.get_running_loop()
        fallback_last_emit = fallback_loop.time()
        while True:
            await asyncio.sleep(1)
            try:
                new_events = await svc.load_session_events(
                    tenant_id=tenant_id,
                    session_id=session_id,
                    after_sequence=current_seq,
                )
            except Exception:
                LOGGER.warning(
                    "SSE 轮询失败，跳过本轮",
                    extra={"session_id": str(session_id), "tenant_id": tenant_id},
                )
                new_events = []
            for event in new_events:
                if event.sequence is not None:
                    current_seq = event.sequence
                yield event_frame(event)
            if new_events:
                fallback_last_emit = fallback_loop.time()
            elif fallback_loop.time() - fallback_last_emit >= 15.0:
                fallback_last_emit = fallback_loop.time()
                yield ": ping\n\n"
        return

    delta_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)

    async def forward_deltas() -> None:
        try:
            async for frame in subscriber.subscribe(
                tenant_id=tenant_id,
                session_id=session_id,
            ):
                try:
                    delta_queue.put_nowait(dict(frame))
                except asyncio.QueueFull:
                    LOGGER.warning(
                        "SSE delta 队列已满，丢弃瞬时流片段",
                        extra={"session_id": str(session_id)},
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.warning(
                "SSE Redis delta 订阅结束，继续使用 EventStore 轮询",
                extra={"session_id": str(session_id)},
            )

    async def poll_events() -> list[Any]:
        return await svc.load_session_events(
            tenant_id=tenant_id,
            session_id=session_id,
            after_sequence=current_seq,
        )

    subscriber_task = asyncio.create_task(forward_deltas(), name="sse-delta-subscriber")
    poll_task = asyncio.create_task(poll_events(), name="sse-event-poll")
    delta_task = asyncio.create_task(delta_queue.get(), name="sse-delta-read")
    # 心跳必须按「距上次出帧多久」判断，不能依赖 asyncio.wait 超时：
    # poll_events 是瞬时完成的查询，wait 每次都立即返回，超时分支永远进不去，
    # 事件流一旦安静下来就不会再吐任何字节，代理侧只能一直阻塞在 read 上。
    heartbeat_seconds = 15.0
    poll_interval_seconds = 1.0
    loop = asyncio.get_running_loop()
    last_emit = loop.time()
    try:
        while True:
            done, _ = await asyncio.wait(
                {poll_task, delta_task},
                timeout=heartbeat_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            emitted = False

            if delta_task in done:
                yield delta_frame(delta_task.result())
                delta_task = asyncio.create_task(delta_queue.get(), name="sse-delta-read")
                emitted = True

            if poll_task in done:
                try:
                    new_events = poll_task.result()
                except Exception:
                    LOGGER.warning(
                        "SSE 轮询失败，跳过本轮",
                        extra={"session_id": str(session_id), "tenant_id": tenant_id},
                    )
                else:
                    for event in new_events:
                        if event.sequence is not None:
                            current_seq = event.sequence
                        yield event_frame(event)
                        emitted = True
                # 轮询本身没有等待时间，必须补一个间隔，否则循环会以数据库
                # 查询的速度空转。
                await asyncio.sleep(poll_interval_seconds)
                poll_task = asyncio.create_task(poll_events(), name="sse-event-poll")

            if emitted:
                last_emit = loop.time()
            elif loop.time() - last_emit >= heartbeat_seconds:
                last_emit = loop.time()
                yield ": ping\n\n"
    finally:
        for task in (subscriber_task, poll_task, delta_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(subscriber_task, poll_task, delta_task, return_exceptions=True)


@router.get(
    "/sessions/{session_id}/events/history",
    dependencies=[Depends(require_visible_session), require_permission("agentos:api:session:read")],
    summary="按序查询 Session 的已落库事件",
    description=(
        "以 JSON 数组一次性返回 Session 的事件，供控制台从事实源重建历史对话。\n\n"
        "与 SSE 接口共用同一份事件和字段结构，但读完即返回，不建立长连接。"
        "`after_sequence` 可选，用于增量补齐。"
    ),
)
async def list_session_events(
    session_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    after_sequence: int | None = None,
) -> list[dict[str, Any]]:
    svc = _get_task_svc(request)
    try:
        events = await svc.load_session_events(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            after_sequence=after_sequence,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return [_event_payload(event) for event in events]


@router.get(
    "/sessions/{session_id}/events",
    dependencies=[
        Depends(require_visible_session),
        require_permission("agentos:api:session:stream"),
    ],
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
            stream_subscriber=request.app.state.container.token_stream_subscriber,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # 禁用 Nginx 缓冲，保证实时推送
        },
    )
