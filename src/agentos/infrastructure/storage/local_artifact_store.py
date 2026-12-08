"""本地文件产物存储：把模型生成的字节写入受控目录并登记 artifacts 行。

规则：
- 落盘路径由**服务端**决定（租户/任务/产物 ID 三段），模型只提供展示名与内容；
  display_name 仅做安全化处理（去分隔符、限长），绝不参与路径拼接。
- storage_uri 是 file:// 绝对路径，只在服务端内部使用，绝不返回给客户端。
- 文件先写临时文件再原子替换，避免半截文件被下载。
- 数据库行与文件不构成同一事务：文件先落盘、再写 READY 行；写行失败时删除文件，
  不让孤儿文件占用空间。
"""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

from agentos.domain.artifact import Artifact, ArtifactType
from agentos.domain.ports import UnitOfWork
from agentos.infrastructure.tools.tool_context import (
    ArtifactSink,
    ArtifactSinkFactory,
    WrittenArtifact,
)

_UNSAFE_NAME_RE = re.compile(r"[^\w一-鿿.()\[\]（）、\- ]+", re.UNICODE)
_MAX_DISPLAY_NAME_CHARS = 120
_MAX_FILE_BYTES = 32 * 1024 * 1024


class ArtifactStorageError(RuntimeError):
    """产物写入失败（目录不可用、超出大小上限、登记失败等）。"""


def sanitize_display_name(raw: str, *, default: str = "artifact.txt") -> str:
    """把模型给出的文件名收敛为安全的展示名。

    只保留字母数字、汉字、常见标点与空格；去掉路径分隔符与首尾空白，
    防止 ``../``、绝对路径或控制字符进入展示层。
    """
    name = str(raw or "").strip().replace("\\", "/").split("/")[-1]
    name = _UNSAFE_NAME_RE.sub("", name).strip(" .")
    if not name:
        name = default
    if len(name) > _MAX_DISPLAY_NAME_CHARS:
        stem, dot, ext = name.rpartition(".")
        if dot and len(ext) <= 12:
            name = f"{stem[: _MAX_DISPLAY_NAME_CHARS - len(ext) - 1]}.{ext}"
        else:
            name = name[:_MAX_DISPLAY_NAME_CHARS]
    return name


class LocalArtifactSink(ArtifactSink):
    """把字节写入 ``root/tenant/task/artifact_id.ext`` 并登记 READY 行。"""

    def __init__(
        self,
        *,
        root: Path,
        uow_factory: Callable[[], UnitOfWork],
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        run_id: str | None,
        step_id: str | None,
    ) -> None:
        self._root = root
        self._uow_factory = uow_factory
        self._tenant_id = tenant_id
        self._session_id = session_id
        self._task_id = task_id
        self._run_id = run_id
        self._step_id = step_id

    async def write(
        self,
        *,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> WrittenArtifact:
        if len(content) > _MAX_FILE_BYTES:
            raise ArtifactStorageError(
                f"产物超过 {_MAX_FILE_BYTES // (1024 * 1024)} MiB 上限，请拆分后重试"
            )
        if not content:
            raise ArtifactStorageError("产物内容为空，未写入")

        safe_name = sanitize_display_name(display_name)
        extension = safe_name.rpartition(".")[2].lower() if "." in safe_name else ""

        artifact = Artifact.create(
            tenant_id=self._tenant_id,
            task_id=uuid.UUID(str(self._task_id)) if self._task_id else uuid.uuid4(),
            run_id=uuid.UUID(str(self._run_id)) if self._run_id else uuid.uuid4(),
            # step_id 由 Runtime 传入 tool_call.id（模型侧任意字符串），非 UUID 时置空。
            step_id=_optional_uuid(self._step_id),
            artifact_type=artifact_type,
            display_name=safe_name,
            storage_uri="",
            mime_type=mime_type,
            metadata={
                "session_id": self._session_id,
                **(metadata or {}),
            },
        )
        artifact_id = artifact.id

        # 目录按租户/任务分层，文件名只用服务端生成的 ID（加扩展名便于排查）。
        task_segment = str(self._task_id or "no-task")
        target_dir = self._root / self._tenant_id / task_segment
        file_name = f"{artifact_id}.{extension}" if extension else str(artifact_id)
        target_path = target_dir / file_name

        await asyncio.to_thread(self._write_atomic, target_dir, target_path, content)

        artifact = _with_storage_uri(
            artifact.mark_ready(size_bytes=len(content)),
            storage_uri=target_path.resolve().as_uri(),
        )

        try:
            uow = self._uow_factory()
            async with uow as u:
                await u.artifacts.save(artifact)
                await u.commit()
        except Exception as exc:
            await asyncio.to_thread(_unlink_quietly, target_path)
            raise ArtifactStorageError(f"产物登记失败：{exc}") from exc

        return WrittenArtifact(
            artifact_id=str(artifact.id),
            display_name=safe_name,
            mime_type=mime_type,
            size_bytes=len(content),
            artifact_type=artifact_type,
        )

    @staticmethod
    def _write_atomic(directory: Path, path: Path, content: bytes) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        temp_path = directory / f".{path.name}.tmp"
        try:
            with temp_path.open("wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, path)
        except OSError as exc:
            _unlink_quietly(temp_path)
            raise ArtifactStorageError(f"产物落盘失败：{exc}") from exc


def _optional_uuid(raw: str | None) -> uuid.UUID | None:
    """把可能不是 UUID 的标识转为 UUID；不合法时返回 None（不阻断写入）。"""
    if not raw:
        return None
    try:
        return uuid.UUID(str(raw))
    except (ValueError, TypeError, AttributeError):
        return None


def _with_storage_uri(artifact: Artifact, *, storage_uri: str) -> Artifact:
    """回填落盘位置（dataclass 冻结，重建实例）。"""
    return Artifact(
        id=artifact.id,
        tenant_id=artifact.tenant_id,
        task_id=artifact.task_id,
        run_id=artifact.run_id,
        step_id=artifact.step_id,
        artifact_type=artifact.artifact_type,
        display_name=artifact.display_name,
        storage_uri=storage_uri,
        mime_type=artifact.mime_type,
        size_bytes=artifact.size_bytes,
        status=artifact.status,
        metadata=artifact.metadata,
        created_at=artifact.created_at,
        updated_at=artifact.updated_at,
    )


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


class LocalArtifactSinkFactory(ArtifactSinkFactory):
    """按调用上下文构造 sink；未配置存储目录或缺少任务上下文时返回 None。

    任务上下文是硬要求：产物必须挂在某个 Task 上才能被客户端按任务列出。
    """

    def __init__(
        self,
        *,
        root: str | os.PathLike[str],
        uow_factory: Callable[[], UnitOfWork],
    ) -> None:
        self._root = Path(root).expanduser()
        self._uow_factory = uow_factory

    @property
    def root(self) -> Path:
        return self._root

    def build(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        task_id: str | None,
        run_id: str | None,
        step_id: str | None,
    ) -> ArtifactSink | None:
        if not tenant_id or not task_id:
            return None
        try:
            uuid.UUID(str(task_id))
        except (ValueError, TypeError):
            return None
        return LocalArtifactSink(
            root=self._root,
            uow_factory=self._uow_factory,
            tenant_id=tenant_id,
            session_id=session_id,
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
        )


class LocalExecutionArtifactStore:
    """Durable Execution 附件与大结果的本地产物存储实现。

    与 LocalArtifactSink 共用受管根目录与原子落盘语义，并按租户校验
    artifacts 记录及物理路径边界，防止越界读取。
    """

    def __init__(
        self,
        *,
        root: str | os.PathLike[str],
        uow_factory: Callable[[], UnitOfWork],
    ) -> None:
        self._root = Path(root).expanduser()
        self._uow_factory = uow_factory

    @property
    def root(self) -> Path:
        return self._root

    async def write_bytes(
        self,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID | None,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> Artifact:
        if len(content) > _MAX_FILE_BYTES:
            raise ArtifactStorageError(
                f"执行产物超过 {_MAX_FILE_BYTES // (1024 * 1024)} MiB 上限，拒绝写入"
            )
        if not content:
            raise ArtifactStorageError("执行产物内容为空，未写入")

        safe_name = sanitize_display_name(display_name)
        extension = safe_name.rpartition(".")[2].lower() if "." in safe_name else ""
        artifact = Artifact.create(
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id or uuid.uuid4(),
            step_id=None,
            artifact_type=artifact_type,
            display_name=safe_name,
            storage_uri="",
            mime_type=mime_type,
            metadata=dict(metadata or {}),
        )
        target_dir = self._root / tenant_id / str(task_id)
        file_name = f"{artifact.id}.{extension}" if extension else str(artifact.id)
        target_path = target_dir / file_name

        await asyncio.to_thread(LocalArtifactSink._write_atomic, target_dir, target_path, content)
        ready_artifact = _with_storage_uri(
            artifact.mark_ready(size_bytes=len(content)),
            storage_uri=target_path.resolve().as_uri(),
        )
        try:
            uow = self._uow_factory()
            async with uow as u:
                await u.artifacts.save(ready_artifact)
                await u.commit()
        except Exception as exc:
            await asyncio.to_thread(_unlink_quietly, target_path)
            raise ArtifactStorageError(f"执行产物登记失败：{exc}") from exc
        return ready_artifact

    async def read_bytes(
        self,
        *,
        tenant_id: str,
        artifact_id: uuid.UUID,
    ) -> tuple[Artifact, bytes] | None:
        uow = self._uow_factory()
        async with uow as u:
            artifact = await u.artifacts.get(artifact_id, tenant_id)
        if artifact is None:
            return None
        path = self._resolve_path(artifact)
        if path is None:
            return None
        try:
            content = await asyncio.to_thread(path.read_bytes)
        except OSError:
            return None
        return artifact, content

    def _resolve_path(self, artifact: Artifact) -> Path | None:
        parsed = urlparse(artifact.storage_uri)
        if parsed.scheme != "file":
            return None
        root = self._root.resolve()
        try:
            path = Path(url2pathname(unquote(parsed.path))).resolve()
        except (OSError, ValueError):
            return None
        if root != path and root not in path.parents:
            return None
        return path


def utc_now() -> datetime:
    """当前 UTC 时间（供测试注入替身用）。"""
    return datetime.now(UTC)
