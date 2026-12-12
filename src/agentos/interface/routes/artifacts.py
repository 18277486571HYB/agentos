"""产物（模型写出的文件）HTTP 路由。

规则：
- 租户/会话归属由 ArtifactApplicationService 校验，跨租户一律 404。
- 只返回展示元数据与文件字节；storage_uri 与物理路径不进入响应。
- 内容以 inline 返回，前端据此预览（md/txt）或下载（docx 等）。
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Request, Response

from agentos.domain.artifact import ArtifactStatus
from agentos.domain.errors import NotFoundError, PolicyViolationError
from agentos.interface.auth_deps import PrincipalDep
from agentos.interface.dto import ArtifactResponse
from agentos.interface.permission_guard import require_permission

if TYPE_CHECKING:
    from agentos.application.artifact_service import ArtifactApplicationService

router = APIRouter(prefix="/v1", tags=["产物"])


def _get_artifact_svc(request: Request) -> ArtifactApplicationService:
    from agentos.application.artifact_service import ArtifactApplicationService

    container = request.app.state.container
    uow_factory = container.uow_factory
    storage_root = container.config.artifact_storage_dir.strip()
    blob_reader = getattr(container, "artifact_blob_reader", None)
    if uow_factory is None:
        raise HTTPException(status_code=503, detail="数据库连接尚未就绪，请稍后重试")
    if not storage_root and blob_reader is None:
        raise HTTPException(status_code=503, detail="产物存储未配置，暂不可读取文件")
    return ArtifactApplicationService(
        uow_factory(),
        storage_root=storage_root,
        blob_reader=blob_reader,
    )


@router.get(
    "/sessions/{session_id}/tasks/{task_id}/artifacts",
    dependencies=[require_permission("agentos:api:artifact:read")],
    summary="列出 Task 产出的文件",
    description="列出模型通过内置文档写入工具保存的文件，按创建时间升序。",
    response_model=list[ArtifactResponse],
)
async def list_task_artifacts(
    session_id: uuid.UUID,
    task_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
) -> list[ArtifactResponse]:
    svc = _get_artifact_svc(request)
    try:
        artifacts = await svc.list_by_task(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            task_id=task_id,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return [ArtifactResponse.from_domain(a) for a in artifacts]


@router.get(
    "/sessions/{session_id}/artifacts/{artifact_id}/content",
    dependencies=[require_permission("agentos:api:artifact:read")],
    summary="读取产物内容",
    description=(
        "返回文件的原始字节，`Content-Disposition: inline`，"
        "供前端预览（md / txt）或下载（docx 等）。"
    ),
)
async def get_artifact_content(
    session_id: uuid.UUID,
    artifact_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    download: bool = False,
) -> Response:
    svc = _get_artifact_svc(request)
    try:
        artifact, content = await svc.read_content(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            artifact_id=artifact_id,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PolicyViolationError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    if artifact.status != ArtifactStatus.READY:
        raise HTTPException(status_code=409, detail="产物尚未就绪或已失效")

    disposition = "attachment" if download else "inline"
    ascii_name = artifact.display_name.encode("ascii", "replace").decode("ascii")
    encoded_name = quote(artifact.display_name)
    return Response(
        content=content,
        media_type=artifact.mime_type or "application/octet-stream",
        headers={
            "Content-Disposition": (
                f"{disposition}; filename=\"{ascii_name}\"; filename*=UTF-8''{encoded_name}"
            ),
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, max-age=60",
        },
    )


@router.get(
    "/sessions/{session_id}/artifacts/{artifact_id}/download-url",
    dependencies=[require_permission("agentos:api:artifact:read")],
    summary="获取产物短期预签名下载链接（对象存储模式）",
    description=(
        "当产物存储在 S3/MinIO/OSS 时返回短期预签名下载 URL；本地文件模式请直接访问 /content。"
    ),
)
async def get_artifact_download_url(
    session_id: uuid.UUID,
    artifact_id: uuid.UUID,
    principal: PrincipalDep,
    request: Request,
    download: bool = False,
) -> dict[str, object]:
    svc = _get_artifact_svc(request)
    expires = int(getattr(request.app.state.container.config, "s3_presign_expires_seconds", 300))
    try:
        artifact, url = await svc.get_download_url(
            tenant_id=principal.tenant_id,
            session_id=session_id,
            artifact_id=artifact_id,
            expires_seconds=expires,
            download=download,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PolicyViolationError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    if artifact.status != ArtifactStatus.READY:
        raise HTTPException(status_code=409, detail="产物尚未就绪或已失效")
    if url is None:
        raise HTTPException(
            status_code=409, detail="当前产物为本地存储，请直接请求 /content 接口读取"
        )
    return {
        "artifact_id": str(artifact.id),
        "download_url": url,
        "expires_in_seconds": expires,
    }


__all__ = ["router"]
