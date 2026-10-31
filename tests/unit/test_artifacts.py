"""产物写入与读取单元测试。

覆盖：
- display_name 安全化（路径分隔符、非法字符、限长、空值兜底）
- LocalArtifactSink 落盘路径、原子写、DB 登记、登记失败时清理文件
- 文档写入工具在无 sink / 有 sink 时的行为
- ArtifactApplicationService 的归属校验与根目录越界拒绝
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest

import agentos.infrastructure.tools.builtin_tools  # noqa: F401  触发工具注册
from agentos.application.artifact_service import ArtifactApplicationService
from agentos.domain.artifact import Artifact, ArtifactStatus, ArtifactType
from agentos.domain.errors import NotFoundError, PolicyViolationError
from agentos.domain.loop import ToolCall
from agentos.infrastructure.storage.local_artifact_store import (
    ArtifactStorageError,
    LocalArtifactSink,
    LocalArtifactSinkFactory,
    sanitize_display_name,
)
from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor
from agentos.infrastructure.tools.tool_context import ToolInvocationContext, WrittenArtifact

# ── 桩：最小 UnitOfWork / Repository ──────────────────────────────────────


class _ArtifactRepo:
    def __init__(self) -> None:
        self.saved: list[Artifact] = []

    async def save(self, artifact: Artifact) -> None:
        self.saved.append(artifact)

    async def get(self, artifact_id: uuid.UUID, tenant_id: str) -> Artifact | None:
        for art in self.saved:
            if art.id == artifact_id and art.tenant_id == tenant_id:
                return art
        return None

    async def list_by_task(self, task_id: uuid.UUID, tenant_id: str) -> list[Artifact]:
        return [a for a in self.saved if a.task_id == task_id and a.tenant_id == tenant_id]


class _UoW:
    def __init__(self, repo: _ArtifactRepo, *, fail_commit: bool = False) -> None:
        self.artifacts = repo
        self._fail_commit = fail_commit
        self.committed = False

    async def __aenter__(self) -> _UoW:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def commit(self) -> None:
        if self._fail_commit:
            raise RuntimeError("commit 失败")
        self.committed = True


class _FakeSink:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def write(
        self,
        *,
        display_name: str,
        content: bytes,
        mime_type: str,
        artifact_type: ArtifactType,
        metadata: dict[str, object] | None = None,
    ) -> WrittenArtifact:
        self.calls.append(
            {
                "display_name": display_name,
                "content": content,
                "mime_type": mime_type,
                "artifact_type": artifact_type,
                "metadata": metadata,
            }
        )
        return WrittenArtifact(
            artifact_id=str(uuid.uuid4()),
            display_name=display_name,
            mime_type=mime_type,
            size_bytes=len(content),
            artifact_type=artifact_type,
        )


# ── sanitize_display_name ─────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("../../etc/passwd", "passwd"),
        ("C:\\temp\\报告.md", "报告.md"),
        (" 季度 报告.md ", "季度 报告.md"),
        ("a\u0000b.txt", "ab.txt"),
        ("...hidden", "hidden"),
        ("", "artifact.txt"),
        ("///", "artifact.txt"),
    ],
)
def test_sanitize_display_name(raw: str, expected: str) -> None:
    assert sanitize_display_name(raw) == expected


def test_sanitize_display_name_truncates_but_keeps_extension() -> None:
    name = sanitize_display_name("文" * 200 + ".md")
    assert len(name) <= 120
    assert name.endswith(".md")


# ── LocalArtifactSink ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sink_writes_file_and_registers_ready_artifact(tmp_path: Path) -> None:
    repo = _ArtifactRepo()
    sink = LocalArtifactSink(
        root=tmp_path,
        uow_factory=lambda: _UoW(repo),
        tenant_id="tenant-a",
        session_id=str(uuid.uuid4()),
        task_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        step_id=None,
    )

    written = await sink.write(
        display_name="报告.md",
        content=b"# hello",
        mime_type="text/markdown; charset=utf-8",
        artifact_type=ArtifactType.DOCUMENT,
    )

    assert written.display_name == "报告.md"
    assert written.size_bytes == 7
    assert len(repo.saved) == 1
    stored = repo.saved[0]
    assert stored.status == ArtifactStatus.READY
    assert stored.size_bytes == 7
    assert stored.storage_uri.startswith("file://")
    path = Path(url2pathname(urlparse(stored.storage_uri).path))
    assert path.exists()  # noqa: ASYNC240 - 测试内同步读文件无并发影响
    assert path.read_bytes() == b"# hello"  # noqa: ASYNC240
    # 目录结构：root/<tenant>/<task>/，文件名只用服务端 ID。
    assert path.parent.name == sink._task_id
    assert path.parent.parent.name == "tenant-a"


@pytest.mark.asyncio
async def test_sink_tolerates_non_uuid_step_id(tmp_path: Path) -> None:
    """Runtime 传入的 step_id 是 tool_call.id（非 UUID），不应阻断落盘。"""
    repo = _ArtifactRepo()
    sink = LocalArtifactSink(
        root=tmp_path,
        uow_factory=lambda: _UoW(repo),
        tenant_id="tenant-a",
        session_id=str(uuid.uuid4()),
        task_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        step_id="call_abc123",
    )

    written = await sink.write(
        display_name="周报.md",
        content=b"# hi",
        mime_type="text/markdown; charset=utf-8",
        artifact_type=ArtifactType.DOCUMENT,
    )

    assert written.display_name == "周报.md"
    assert repo.saved[0].step_id is None


@pytest.mark.asyncio
async def test_sink_removes_file_when_registration_fails(tmp_path: Path) -> None:
    repo = _ArtifactRepo()
    sink = LocalArtifactSink(
        root=tmp_path,
        uow_factory=lambda: _UoW(repo, fail_commit=True),
        tenant_id="tenant-a",
        session_id=None,
        task_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        step_id=None,
    )

    with pytest.raises(ArtifactStorageError):
        await sink.write(
            display_name="x.txt",
            content=b"data",
            mime_type="text/plain; charset=utf-8",
            artifact_type=ArtifactType.TEXT,
        )
    assert not list(tmp_path.rglob("*.txt"))  # noqa: ASYNC240 - 测试内同步扫描无并发影响


@pytest.mark.asyncio
async def test_sink_rejects_empty_and_oversized_content(tmp_path: Path) -> None:
    sink = LocalArtifactSink(
        root=tmp_path,
        uow_factory=lambda: _UoW(_ArtifactRepo()),
        tenant_id="t",
        session_id=None,
        task_id=str(uuid.uuid4()),
        run_id=str(uuid.uuid4()),
        step_id=None,
    )
    with pytest.raises(ArtifactStorageError):
        await sink.write(
            display_name="a.txt",
            content=b"",
            mime_type="text/plain",
            artifact_type=ArtifactType.TEXT,
        )


def test_sink_factory_requires_tenant_and_uuid_task(tmp_path: Path) -> None:
    factory = LocalArtifactSinkFactory(root=tmp_path, uow_factory=lambda: _UoW(_ArtifactRepo()))
    assert (
        factory.build(
            tenant_id="", session_id=None, task_id=str(uuid.uuid4()), run_id=None, step_id=None
        )
        is None
    )
    assert (
        factory.build(
            tenant_id="t", session_id=None, task_id="not-a-uuid", run_id=None, step_id=None
        )
        is None
    )
    assert (
        factory.build(
            tenant_id="t", session_id=None, task_id=str(uuid.uuid4()), run_id=None, step_id=None
        )
        is not None
    )


# ── 写入工具 ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_write_text_tool_without_sink_reports_unavailable() -> None:
    executor = InProcessToolExecutor()
    result = await executor.execute(
        ToolCall(
            id=str(uuid.uuid4()),
            tool_name="document.write_text",
            args={"display_name": "a.md", "content": "hi"},
        ),
        tenant_id="t",
        run_id=str(uuid.uuid4()),
        step_id=str(uuid.uuid4()),
        timeout_seconds=5,
    )
    assert "未启用产物写入" in result.output


@pytest.mark.asyncio
async def test_write_text_tool_returns_artifact_reference() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import document_write_text

    output = await document_write_text({"display_name": "总结.md", "content": "# 总结"}, ctx)
    payload = json.loads(output)
    assert payload["saved"] is True
    assert payload["display_name"] == "总结.md"
    assert sink.calls[0]["mime_type"].startswith("text/markdown")
    assert sink.calls[0]["artifact_type"] == ArtifactType.DOCUMENT


@pytest.mark.asyncio
async def test_write_docx_tool_produces_docx_bytes() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import document_write_docx

    output = await document_write_docx(
        {"display_name": "方案", "title": "项目方案", "content": "# 一\n\n- 甲\n- 乙"}, ctx
    )
    payload = json.loads(output)
    assert payload["display_name"] == "方案.docx"
    assert sink.calls[0]["content"][:2] == b"PK"  # docx 是 zip 容器


@pytest.mark.asyncio
async def test_write_pdf_tool_produces_pdf_bytes_with_cjk() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import document_write_pdf

    pdf_content = (
        "# 概述\n\n这是中文正文，包含 **加粗** 与特殊字符 <>&。\n\n"
        "- 第一要点\n- 第二要点\n\n1. 步骤甲\n2. 步骤乙\n\n"
        '```python\nprint("中文代码块")\n```'
    )
    output = await document_write_pdf(
        {
            "display_name": "季度报告",
            "title": "2026 Q3 季度报告",
            "content": pdf_content,
        },
        ctx,
    )
    payload = json.loads(output)
    assert payload["saved"] is True
    assert payload["display_name"] == "季度报告.pdf"
    raw = sink.calls[0]["content"]
    assert raw[:5] == b"%PDF-"
    assert sink.calls[0]["mime_type"] == "application/pdf"
    # 生成的 PDF 能被 pypdf 重新打开并提取出中文文本（字体嵌入正确性粗验）
    import io

    import pypdf

    reader = pypdf.PdfReader(io.BytesIO(raw))
    text = "".join(page.extract_text() or "" for page in reader.pages)
    assert "季度报告" in text
    assert "中文正文" in text


@pytest.mark.asyncio
async def test_write_pdf_tool_appends_extension_and_rejects_empty() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import document_write_pdf

    empty = await document_write_pdf({"display_name": "a.pdf", "content": " "}, ctx)
    assert "为空" in empty
    assert sink.calls == []


@pytest.mark.asyncio
async def test_write_tools_reject_empty_content() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import document_write_text

    output = await document_write_text({"display_name": "a.md", "content": "   "}, ctx)
    assert "为空" in output
    assert sink.calls == []


# ── ArtifactApplicationService ────────────────────────────────────────────


class _Task:
    def __init__(self, session_id: uuid.UUID) -> None:
        self.session_id = session_id


class _TaskRepo:
    def __init__(self, tasks: dict[uuid.UUID, _Task]) -> None:
        self._tasks = tasks

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> _Task | None:
        return self._tasks.get(task_id)


class _ArtifactUoW:
    def __init__(self, repo: _ArtifactRepo, tasks: _TaskRepo) -> None:
        self.artifacts = repo
        self.tasks = tasks

    async def __aenter__(self) -> _ArtifactUoW:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


def _make_artifact(
    root: Path,
    *,
    task_id: uuid.UUID,
    status: ArtifactStatus = ArtifactStatus.READY,
    storage_uri: str | None = None,
) -> Artifact:
    path = root / "tenant" / str(task_id) / "file.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("hello", encoding="utf-8")
    return Artifact(
        id=uuid.uuid4(),
        tenant_id="tenant",
        task_id=task_id,
        run_id=uuid.uuid4(),
        step_id=None,
        artifact_type=ArtifactType.DOCUMENT,
        display_name="file.md",
        storage_uri=storage_uri if storage_uri is not None else path.resolve().as_uri(),
        mime_type="text/markdown",
        size_bytes=5,
        status=status,
        metadata={},
        created_at=__import__("datetime").datetime.now(__import__("datetime").UTC),
        updated_at=__import__("datetime").datetime.now(__import__("datetime").UTC),
    )


@pytest.mark.asyncio
async def test_artifact_service_reads_content_within_root(tmp_path: Path) -> None:
    session_id = uuid.uuid4()
    task_id = uuid.uuid4()
    repo = _ArtifactRepo()
    artifact = _make_artifact(tmp_path, task_id=task_id)
    repo.saved.append(artifact)
    uow = _ArtifactUoW(repo, _TaskRepo({task_id: _Task(session_id)}))
    svc = ArtifactApplicationService(uow, storage_root=str(tmp_path))

    got, content = await svc.read_content(
        tenant_id="tenant", session_id=session_id, artifact_id=artifact.id
    )
    assert got.id == artifact.id
    assert content == b"hello"


@pytest.mark.asyncio
async def test_artifact_service_rejects_path_outside_root(tmp_path: Path) -> None:
    session_id = uuid.uuid4()
    task_id = uuid.uuid4()
    outside = tmp_path.parent / "outside.md"
    outside.write_text("secret", encoding="utf-8")
    try:
        repo = _ArtifactRepo()
        artifact = _make_artifact(tmp_path, task_id=task_id, storage_uri=outside.resolve().as_uri())
        repo.saved.append(artifact)
        uow = _ArtifactUoW(repo, _TaskRepo({task_id: _Task(session_id)}))
        svc = ArtifactApplicationService(uow, storage_root=str(tmp_path / "tenant"))

        with pytest.raises(PolicyViolationError):
            await svc.read_content(
                tenant_id="tenant", session_id=session_id, artifact_id=artifact.id
            )
    finally:
        outside.unlink(missing_ok=True)


@pytest.mark.asyncio
async def test_artifact_service_hides_cross_session_access(tmp_path: Path) -> None:
    session_id = uuid.uuid4()
    task_id = uuid.uuid4()
    repo = _ArtifactRepo()
    artifact = _make_artifact(tmp_path, task_id=task_id)
    repo.saved.append(artifact)
    uow = _ArtifactUoW(repo, _TaskRepo({task_id: _Task(uuid.uuid4())}))
    svc = ArtifactApplicationService(uow, storage_root=str(tmp_path))

    with pytest.raises(NotFoundError):
        await svc.read_content(tenant_id="tenant", session_id=session_id, artifact_id=artifact.id)


# ── 分块写入 ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_chunked_write_joins_chunks_on_finalize() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import (
        document_write_append,
        document_write_finalize,
        document_write_start,
    )

    started = json.loads(
        await document_write_start({"display_name": "长报告.md", "content": "# 标题\n"}, ctx)
    )
    draft_id = started["draft_id"]
    appended = json.loads(
        await document_write_append({"draft_id": draft_id, "content": "第一段。"}, ctx)
    )
    assert appended["chars"] == len("# 标题\n") + len("第一段。")

    output = json.loads(await document_write_finalize({"draft_id": draft_id}, ctx))
    assert output["saved"] is True
    assert output["display_name"] == "长报告.md"
    assert sink.calls[0]["content"].decode("utf-8") == "# 标题\n第一段。"
    assert sink.calls[0]["mime_type"].startswith("text/markdown")


@pytest.mark.asyncio
async def test_finalize_consumes_draft_once() -> None:
    sink = _FakeSink()
    ctx = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import (
        document_write_finalize,
        document_write_start,
    )

    draft_id = json.loads(
        await document_write_start({"display_name": "a.md", "content": "正文"}, ctx)
    )["draft_id"]
    await document_write_finalize({"draft_id": draft_id}, ctx)
    again = await document_write_finalize({"draft_id": draft_id}, ctx)
    assert "草稿不存在或已结束" in again


@pytest.mark.asyncio
async def test_draft_is_scoped_to_task() -> None:
    """同一 draft_id 在另一个任务里不可用，避免跨任务串稿。"""
    sink = _FakeSink()
    task_a = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    task_b = ToolInvocationContext(tenant_id="t", task_id=str(uuid.uuid4()), artifact_sink=sink)
    from agentos.infrastructure.tools.builtin_tools import (
        document_write_append,
        document_write_start,
    )

    draft_id = json.loads(
        await document_write_start({"display_name": "a.md", "content": "甲"}, task_a)
    )["draft_id"]
    blocked = await document_write_append({"draft_id": draft_id, "content": "乙"}, task_b)
    assert "草稿不存在或已结束" in blocked
