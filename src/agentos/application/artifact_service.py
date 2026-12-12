"""ArtifactApplicationService：模型产出文件的查询与内容读取。

规则：
- 归属校验全部在服务内完成：任务必须属于当前租户且属于请求的 Session；
  产物必须属于该任务。任何不匹配统一抛 NotFoundError，不泄露跨租户信息。
- storage_uri 只在服务内部使用；返回给调用方的产物不包含物理路径。
- 读取前校验解析后的真实路径位于配置的产物根目录内，防止越界读取。
"""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

from agentos.domain.artifact import Artifact
from agentos.domain.errors import NotFoundError, PolicyViolationError

if TYPE_CHECKING:
    from agentos.application.ports.artifact_storage import ArtifactBlobReader
    from agentos.domain.ports import UnitOfWork


class ArtifactApplicationService:
    """聚合产物列表与内容读取用例的应用服务。"""

    def __init__(
        self,
        uow: UnitOfWork,
        *,
        storage_root: str = "",
        blob_reader: ArtifactBlobReader | None = None,
    ) -> None:
        self._uow = uow
        self._storage_root = storage_root
        self._blob_reader = blob_reader

    async def list_by_task(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
    ) -> list[Artifact]:
        """列出任务产出的文件（按创建时间升序）。"""
        async with self._uow as uow:
            task = await uow.tasks.get(task_id, tenant_id)
            if task is None or task.session_id != session_id:
                raise NotFoundError("Task", str(task_id))
            return await uow.artifacts.list_by_task(task_id, tenant_id)

    async def _load_authorized_artifact(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        artifact_id: uuid.UUID,
    ) -> Artifact:
        async with self._uow as uow:
            artifact = await uow.artifacts.get(artifact_id, tenant_id)
            if artifact is None:
                raise NotFoundError("Artifact", str(artifact_id))
            task = await uow.tasks.get(artifact.task_id, tenant_id)
            if task is None or task.session_id != session_id:
                raise NotFoundError("Artifact", str(artifact_id))
        return artifact

    async def read_content(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        artifact_id: uuid.UUID,
    ) -> tuple[Artifact, bytes]:
        """读取产物内容；返回元数据与文件字节。"""
        artifact = await self._load_authorized_artifact(
            tenant_id=tenant_id,
            session_id=session_id,
            artifact_id=artifact_id,
        )
        if self._blob_reader is not None:
            content = await self._blob_reader.read_bytes(artifact)
            return artifact, content
        path = self._resolve_path(artifact)
        try:
            # 产物可能很大，同步 read_bytes 会阻塞 API 事件循环；
            # 写路径已用 to_thread 隔离，读路径对称处理。
            content = await asyncio.to_thread(path.read_bytes)
        except OSError as exc:
            raise NotFoundError("Artifact", str(artifact_id)) from exc
        return artifact, content

    async def get_download_url(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        artifact_id: uuid.UUID,
        expires_seconds: int = 300,
        download: bool = False,
    ) -> tuple[Artifact, str | None]:
        """签发短期预签名下载 URL；不支持预签名（如本地文件）时返回 (artifact, None)。"""
        artifact = await self._load_authorized_artifact(
            tenant_id=tenant_id,
            session_id=session_id,
            artifact_id=artifact_id,
        )
        if self._blob_reader is None:
            return artifact, None
        url = self._blob_reader.generate_presigned_url(
            artifact,
            expires_seconds=expires_seconds,
            download=download,
        )
        return artifact, url

    def _resolve_path(self, artifact: Artifact) -> Path:
        """把 storage_uri 解析为受管目录内的真实路径。"""
        parsed = urlparse(artifact.storage_uri)
        if parsed.scheme != "file":
            raise PolicyViolationError("产物存储方式不支持在线读取")
        root = Path(self._storage_root).expanduser().resolve()
        try:
            # Windows 下 file:///D:/x 的 path 是 /D:/x，需经 url2pathname 还原盘符。
            path = Path(url2pathname(unquote(parsed.path))).resolve()
        except (OSError, ValueError) as exc:
            raise NotFoundError("Artifact", str(artifact.id)) from exc
        if root != path and root not in path.parents:
            # 数据库行被篡改成根目录之外时一律拒绝，不做任何回退。
            raise PolicyViolationError("产物路径不在受管目录内")
        return path
