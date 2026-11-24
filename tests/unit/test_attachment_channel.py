"""附件通道单元测试：提交期校验、内存解析器命中/未命中与文档解析。

附件不落盘、不落库，字节只随任务在内存中传递；因此这里不依赖数据库、
共享目录或任何外部服务，验证的是路由层校验函数、InlineAttachmentResolver
与经 InProcessToolExecutor 的真实文档解析。

提交期准入（扩展名/大小）由本租户解析后的 Settings 决定，测试用一个可控的
假解析器注入 SettingsSnapshot，覆盖「收紧后拒绝」与「回落默认」两种路径。
"""

from __future__ import annotations

import io
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

# 导入内置工具模块，触发 @register_tool 注册。
import agentos.infrastructure.tools.builtin_tools  # noqa: F401
from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.errors import InvalidArgumentError
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import MessageRole, ModelMessage, ToolCall
from agentos.domain.ports_settings import SettingsSnapshot
from agentos.infrastructure.tools.inline_attachment_resolver import (
    AttachmentReadError,
    InlineAttachmentResolver,
    InlineAttachmentResolverFactory,
)
from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor
from agentos.interface.routes.sessions import (
    _attachment_extension,
    _build_inline_attachments,
)
from agentos.runtime.persistent_agent_loop import PersistentAgentLoop, _with_attachment_note

# ── 最小桩：只实现被测函数用到的能力 ──────────────────────────────────────


class _Upload:
    """最小 UploadFile 替身：只暴露 filename 与异步 read(size)。"""

    def __init__(self, filename: str | None, content: bytes) -> None:
        self.filename = filename
        self._content = content

    async def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            return self._content
        return self._content[:size]


class _FakeResolver:
    """固定返回一个 SettingsSnapshot 的设置解析器替身。"""

    def __init__(self, snapshot: SettingsSnapshot) -> None:
        self._snapshot = snapshot

    async def resolve(self, tenant_id: str) -> SettingsSnapshot:
        return self._snapshot

    def invalidate(self, tenant_id: str | None = None) -> None:
        return None


def _snapshot(
    *,
    max_bytes: int = 20 * 1024 * 1024,
    allowed: frozenset[str] | None = None,
    native_images: bool = True,
) -> SettingsSnapshot:
    return SettingsSnapshot(
        max_bytes=max_bytes,
        allowed_extensions=allowed if allowed is not None else DEFAULT_CATALOG.extensions(),
        native_images_enabled=native_images,
    )


def _request(max_bytes: int = 20 * 1024 * 1024, allowed: frozenset[str] | None = None) -> Any:
    """构造带假设置解析器的请求桩；max_bytes/allowed 模拟租户收紧后的配置。"""
    return SimpleNamespace(
        headers={},
        app=SimpleNamespace(
            state=SimpleNamespace(
                container=SimpleNamespace(
                    settings_resolver=_FakeResolver(_snapshot(max_bytes=max_bytes, allowed=allowed))
                )
            )
        ),
    )


def _inline(extension: str = "docx", content: bytes = b"hi") -> InlineAttachment:
    return InlineAttachment(
        attachment_id=uuid.uuid4().hex,
        display_name=f"报告.{extension}",
        extension=extension,
        content=content,
    )


# ── 提交期校验：扩展名 / 大小 / 空内容 ────────────────────────────────────


def test_extension_helper_handles_dots_and_case() -> None:
    assert _attachment_extension("报告.DOCX") == "docx"
    assert _attachment_extension("a.b.txt") == "txt"
    assert _attachment_extension("noext") == ""
    assert _attachment_extension("") == ""


@pytest.mark.asyncio
async def test_submit_rejects_disallowed_extension() -> None:
    with pytest.raises(InvalidArgumentError):
        await _build_inline_attachments(_request(), "tenant-a", [_Upload("a.exe", b"x")])


@pytest.mark.asyncio
async def test_submit_rejects_extension_tightened_out_by_settings() -> None:
    # Catalog 支持 docx，但本租户把允许集合收紧为仅 txt，docx 应被拒绝。
    with pytest.raises(InvalidArgumentError):
        await _build_inline_attachments(
            _request(allowed=frozenset({"txt"})),
            "tenant-a",
            [_Upload("a.docx", b"x")],
        )


@pytest.mark.asyncio
async def test_submit_rejects_oversize_and_empty() -> None:
    with pytest.raises(InvalidArgumentError):
        await _build_inline_attachments(
            _request(max_bytes=8), "tenant-a", [_Upload("a.txt", b"0123456789")]
        )
    with pytest.raises(InvalidArgumentError):
        await _build_inline_attachments(
            _request(max_bytes=1024), "tenant-a", [_Upload("a.txt", b"")]
        )


@pytest.mark.asyncio
async def test_submit_accepts_and_normalizes_extension() -> None:
    assert await _build_inline_attachments(_request(), "tenant-a", None) == []

    built = await _build_inline_attachments(
        _request(max_bytes=1024), "tenant-a", [_Upload("a.TXT", b"hi")]
    )
    assert len(built) == 1
    assert built[0].extension == "txt"
    assert built[0].content == b"hi"
    assert built[0].size_bytes == 2
    # 每个附件拿到独立的 ID，便于模型按 ID 引用。
    assert built[0].attachment_id


# ── InlineAttachmentResolver：命中与未命中 ────────────────────────────────


@pytest.mark.asyncio
async def test_inline_resolver_reads_carried_attachment() -> None:
    attachment = _inline(extension="txt", content=b"content-bytes")
    resolver = InlineAttachmentResolver([attachment])

    resolved = await resolver.read_attachment(
        tenant_id="tenant-a",
        session_id=None,
        task_id=None,
        attachment_id=attachment.attachment_id,
    )
    assert resolved.content == b"content-bytes"
    assert resolved.extension == "txt"
    assert resolved.display_name == "报告.txt"


@pytest.mark.asyncio
async def test_inline_resolver_rejects_unknown_and_empty() -> None:
    resolver = InlineAttachmentResolver([])
    with pytest.raises(AttachmentReadError):
        await resolver.read_attachment(
            tenant_id="tenant-a",
            session_id=None,
            task_id=None,
            attachment_id="not-carried",
        )

    with_id = InlineAttachmentResolver([_inline()])
    with pytest.raises(AttachmentReadError):
        await with_id.read_attachment(
            tenant_id="tenant-a",
            session_id=None,
            task_id=None,
            attachment_id="另一个任务的附件",
        )


# ── 工厂：附件列表 → 解析器（唯一构造点） ─────────────────────────────────


def test_resolver_factory_returns_none_without_attachments() -> None:
    factory = InlineAttachmentResolverFactory()
    assert factory.build(None) is None
    assert factory.build([]) is None


@pytest.mark.asyncio
async def test_resolver_factory_builds_working_resolver() -> None:
    factory = InlineAttachmentResolverFactory()
    attachment = _inline(extension="txt", content=b"factory-bytes")
    resolver = factory.build([attachment])
    assert resolver is not None
    resolved = await resolver.read_attachment(
        tenant_id="tenant-a",
        session_id=None,
        task_id=None,
        attachment_id=attachment.attachment_id,
    )
    assert resolved.content == b"factory-bytes"


# ── 内置工具：经 ToolExecutor 读取内存中的附件 ────────────────────────────


@pytest.mark.asyncio
async def test_builtin_tool_reads_docx_through_executor() -> None:
    docx = pytest.importorskip("docx")
    buffer = io.BytesIO()
    document = docx.Document()
    document.add_paragraph("季度营收增长 12%")
    document.add_paragraph("下一季度聚焦海外市场")
    document.save(buffer)
    raw = buffer.getvalue()

    attachment = InlineAttachment(
        attachment_id=uuid.uuid4().hex,
        display_name="报告.docx",
        extension="docx",
        content=raw,
    )
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())

    call = ToolCall(
        id="call-1",
        tool_name="document.read_attachment",
        args={"attachment_id": attachment.attachment_id, "max_chars": 5000},
    )
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
        task_id=None,
        attachments=[attachment],
    )
    assert result.error is None
    assert "季度营收增长 12%" in result.output
    assert "下一季度聚焦海外市场" in result.output
    # 进入模型上下文的是解析后的纯文本，而不是原始字节或 base64。
    assert "UEsDB" not in result.output


@pytest.mark.asyncio
async def test_builtin_tool_reports_unknown_attachment_id() -> None:
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())
    call = ToolCall(
        id="call-2",
        tool_name="document.read_attachment",
        args={"attachment_id": "不存在"},
    )
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
        attachments=[_inline()],
    )
    assert result.error is None
    assert "无法读取附件" in result.output


@pytest.mark.asyncio
async def test_builtin_document_read_text_points_to_attachment_tool() -> None:
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())
    call = ToolCall(
        id="call-3", tool_name="document.read_text", args={"content_base64": "UEsDB..."}
    )
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
    )
    assert "document.read_attachment" in result.output


@pytest.mark.asyncio
async def test_builtin_tool_reports_missing_attachments() -> None:
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())
    call = ToolCall(
        id="call-4",
        tool_name="document.read_attachment",
        args={"attachment_id": uuid.uuid4().hex},
    )
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
    )
    assert "未携带任何附件" in result.output


@pytest.mark.asyncio
async def test_builtin_tool_requires_attachment_id() -> None:
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())
    call = ToolCall(id="call-5", tool_name="document.read_attachment", args={})
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
        attachments=[_inline()],
    )
    assert "缺少 attachment_id" in result.output


@pytest.mark.asyncio
async def test_builtin_tool_reports_image_is_not_readable_as_text() -> None:
    """图片附件经工具读取时，必须明确回报「读不了图片」，绝不返回乱码。

    图片本应走原生多模态通道；当模型仍调用文档工具时，工具要让它知道图片
    无法作为文本解析，而不是把二进制按 UTF-8 解出乱码误导模型。
    """
    executor = InProcessToolExecutor(InlineAttachmentResolverFactory())
    png = InlineAttachment(
        attachment_id=uuid.uuid4().hex,
        display_name="图片.png",
        extension="png",
        content=b"\x89PNG\r\n\x1a\n\x00\x01\x02\x03",
    )
    call = ToolCall(
        id="call-6",
        tool_name="document.read_attachment",
        args={"attachment_id": png.attachment_id},
    )
    result = await executor.execute(
        call,
        tenant_id="tenant-a",
        run_id="run-1",
        step_id="step-1",
        timeout_seconds=5,
        session_id=str(uuid.uuid4()),
        attachments=[png],
    )
    assert result.error is None
    assert "图片" in result.output
    assert "只能读取文档文本" in result.output


# ── 多附件：清单必须完整，且每轮都要注入 ──────────────────────────────────


def _doc(attachment_id: str, name: str, extension: str = "md") -> InlineAttachment:
    return InlineAttachment(
        attachment_id=attachment_id,
        display_name=name,
        extension=extension,
        content=b"x" * 10,
    )


def test_attachment_note_lists_every_attachment() -> None:
    """清单必须列出全部附件 ID：模型只能凭这些 ID 调用读取工具。"""
    attachments = [_doc("id-a", "a.md"), _doc("id-b", "b.md"), _doc("id-c", "c.md")]
    snapshot = SimpleNamespace(max_bytes=1024, allowed_extensions=None, native_images_enabled=True)

    note = PersistentAgentLoop._attachment_note(attachments, snapshot)

    assert note is not None
    for attachment in attachments:
        assert attachment.attachment_id in note
        assert attachment.display_name in note


def test_attachment_note_is_inserted_after_last_user_message() -> None:
    """清单插在最后一条用户消息之后，而不是追加在工具结果后面。"""
    messages = (
        ModelMessage(role=MessageRole.SYSTEM, content="指令"),
        ModelMessage(role=MessageRole.USER, content="读取三份文档"),
        ModelMessage(
            role=MessageRole.ASSISTANT,
            content="",
            tool_calls=(ToolCall(id="c1", tool_name="document.read_attachment", args={}),),
        ),
        ModelMessage(role=MessageRole.TOOL, content="第一份内容", tool_call_id="c1"),
    )

    merged = _with_attachment_note(messages, "附件清单")

    assert [message.role for message in merged] == [
        MessageRole.SYSTEM,
        MessageRole.USER,
        MessageRole.SYSTEM,
        MessageRole.ASSISTANT,
        MessageRole.TOOL,
    ]
    assert merged[2].content == "附件清单"


def test_attachment_note_appends_when_no_user_message() -> None:
    """没有用户消息时追加到末尾，保证清单不会丢失。"""
    messages = (ModelMessage(role=MessageRole.SYSTEM, content="指令"),)

    merged = _with_attachment_note(messages, "附件清单")

    assert merged[-1].role == MessageRole.SYSTEM
    assert merged[-1].content == "附件清单"
