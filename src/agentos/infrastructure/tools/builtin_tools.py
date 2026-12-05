"""内置工具函数实现：注册到 InProcessToolExecutor 的 Python 函数。

所有函数通过 @register_tool 装饰器注册，
bootstrap_builtin_plugins() 调用 register_all_builtin_tools() 后即可使用。

工具签名统一为 ``fn(args, ctx)``：args 是模型给出的参数，ctx 是执行器注入的
受信任上下文（租户/会话/任务 + 附件解析器）。读取用户上传文件的工具必须
通过 ctx.attachment_resolver 解析，绝不接受模型直接给出的物理路径或 base64。
"""

from __future__ import annotations

import base64
import json
import re
import uuid as uuid_mod
from datetime import UTC, datetime
from typing import Any, NamedTuple

from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.artifact import ArtifactType
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.offload import run_blocking
from agentos.infrastructure.tools.tool_context import ToolInvocationContext, WrittenArtifact

_ATTACHMENT_ONLY_NOTE = (
    "[错误] 该版本 document.read_text 不再接受 content_base64。"
    "请在消息的附件清单中找到 attachment_id，改用 document.read_attachment 工具，"
    "参数为 {'attachment_id': '<附件ID>', 'mode': 'outline'}。"
)

# 所有可读错误统一前缀，调用方据此跳过目录渲染。
_ERROR_PREFIX = "[错误]"

# 附件读取：默认只给目录与开头，正文按章节/区间二次读取。
# 长文档一次性全文返回是上下文膨胀的主要来源（单份交底书就有 9000+ 字符），
# 而分析任务通常只需要其中一两节。
READ_MODE_OUTLINE = "outline"
READ_MODE_SECTION = "section"
READ_MODE_RANGE = "range"
READ_MODE_FULL = "full"
_OUTLINE_HEAD_CHARS = 800
_SECTION_DEFAULT_CHARS = 6000
_MAX_SECTION_CHARS = 20000

# 标题识别：Markdown 井号、中文序号（一、二、）、多级数字编号（3.2.1 ）
_HEADING_PATTERN = re.compile(
    r"^(?:#{1,6}\s+\S|[一二三四五六七八九十百]+[、.．]\s*\S|\d+(?:\.\d+)*[、.．]\s*\S)"
)
_NUMBERING_PREFIX = re.compile(
    r"^(?:#{1,6}\s+|[一二三四五六七八九十百]+[、.．]|\d+(?:\.\d+)*[、.．])\s*"
)


class _Section(NamedTuple):
    """文档中的一节：标题、在全文中的 [start, end) 字符区间。"""

    title: str
    start: int
    end: int


# ── 文档工具 ───────────────────────────────────────────────────────────────


@register_tool("document.read_attachment")
async def document_read_attachment(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """通过受信任的附件解析器读取用户上传的文档文本。

    模型只提供 attachment_id；租户/会话/任务由执行器注入，解析器据此做归属校验，
    防止读取其他租户或其他会话的附件。文件字节不经过模型。
    """
    return await _read_attachment_text(args, ctx)


@register_tool("document.read_text")
async def document_read_text(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """从已上传附件读取文档文本（兼容入口）。

    仅接受 attachment_id；历史 content_base64 内联模式已停用，避免大文档进入模型上下文。
    """
    if args.get("attachment_id"):
        # 统一转发到按附件读取的实现（模型误用旧名时仍可工作）。
        return await _read_attachment_text(args, ctx)
    return _ATTACHMENT_ONLY_NOTE


async def _read_attachment_text(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    attachment_id = str(args.get("attachment_id", "")).strip()
    mode = str(args.get("mode", "") or "").strip().lower() or READ_MODE_OUTLINE
    if not attachment_id:
        return "[错误] 缺少 attachment_id 参数；请使用附件清单中的附件 ID。"
    if ctx.attachment_resolver is None:
        return "[错误] 本次任务未携带任何附件，无法读取。请确认消息是否附带了文件。"
    if ctx.session_id is None:
        return "[错误] 缺少会话上下文，无法读取附件。"
    try:
        resolved = await ctx.attachment_resolver.read_attachment(
            tenant_id=ctx.tenant_id,
            session_id=ctx.session_id,
            task_id=ctx.task_id,
            attachment_id=attachment_id,
        )
    except Exception as exc:  # 解析器失败需给模型可读原因，便于修正而非静默失败
        return f"[错误] 无法读取附件 {attachment_id}：{exc}"

    # pypdf/python-docx 解析是同步 CPU 重活，大文档可达分钟级，
    # 必须进专用线程池，否则会冻结事件循环饿死续租等后台协程。
    text = await run_blocking(lambda: _extract_text(resolved.content, resolved.extension))
    if text.startswith(_ERROR_PREFIX):
        # 解析失败或图片：原样返回，不再套目录。
        return text
    return _render_attachment(resolved.display_name, text, mode=mode, args=args)


def _render_attachment(display_name: str, text: str, *, mode: str, args: dict[str, Any]) -> str:
    """按读取模式渲染附件内容：目录 / 章节 / 区间 / 全文。"""
    if mode == READ_MODE_FULL:
        return _slice_with_note(text, 0, _clamp_chars(args.get("max_chars"), 20000))
    if mode == READ_MODE_RANGE:
        offset = _clamp_offset(args.get("offset"))
        return _slice_with_note(text, offset, _clamp_chars(args.get("max_chars"), 4000))
    if mode == READ_MODE_SECTION:
        heading = str(args.get("heading", "")).strip()
        if not heading:
            return (
                "[错误] mode=section 需要 heading 参数。"
                "先用 mode=outline 查看章节目录，再按标题名读取。"
            )
        sections = _split_sections(text)
        matched = _match_section(sections, heading)
        if matched is None:
            titles = "\n".join(f"  - {section.title}" for section in sections[:20])
            available = titles or "（该文档没有可识别的标题行）"
            return f"[错误] 未找到章节「{heading}」。可用章节：\n{available}"
        limit = _clamp_chars(args.get("max_chars"), _SECTION_DEFAULT_CHARS)
        body = text[matched.start : matched.end]
        rendered = _slice_with_note(body, 0, limit, base_offset=matched.start)
        return f"章节：{matched.title}（字符 {matched.start}-{matched.end}）\n\n{rendered}"
    return _render_outline(display_name, text)


def _render_outline(display_name: str, text: str) -> str:
    """文档概览：元信息 + 章节目录 + 开头片段。"""
    sections = _split_sections(text)
    lines = [
        f"文档：{display_name}",
        f"总字符数：{len(text)}",
    ]
    if len(sections) <= 1 and not sections[0].title:
        lines.append("章节：未识别到标题行（可按 mode=range + offset 分段读取）")
    else:
        lines.append(f"章节 {len(sections)} 个：")
        for index, section in enumerate(sections, start=1):
            lines.append(
                f"  [{index}] {section.title or '（前言）'} "
                f"chars={section.end - section.start} start={section.start}"
            )
    head = text[:_OUTLINE_HEAD_CHARS]
    lines.append(f"\n开头片段（前 {_OUTLINE_HEAD_CHARS} 字符）：\n{head}")
    if len(text) > _OUTLINE_HEAD_CHARS:
        lines.append(
            "\n后续内容未返回。用 mode=section + heading 读取某一章，"
            "或用 mode=range + offset/max_chars 读取指定片段；"
            "整篇确实需要时再用 mode=full。"
        )
    return "\n".join(lines)


def _split_sections(text: str) -> list[_Section]:
    """按标题行切分文本；无标题时返回单个覆盖全文的节。"""
    sections: list[_Section] = []
    current_title = ""
    current_start = 0
    cursor = 0
    for raw_line in text.splitlines(keepends=True):
        stripped = raw_line.strip()
        if _HEADING_PATTERN.match(stripped):
            if cursor > current_start:
                # 首个标题之前若有正文，单独成节（标题为空，渲染为「前言」）。
                sections.append(_Section(current_title, current_start, cursor))
                current_start = cursor
            current_title = stripped[:80]
        cursor += len(raw_line)
    sections.append(_Section(current_title, current_start, len(text)))
    return sections


def _match_section(sections: list[_Section], heading: str) -> _Section | None:
    """按标题匹配：先精确、再忽略编号、最后子串。"""
    needle = heading.strip().lower()
    for section in sections:
        if section.title.strip().lower() == needle:
            return section
    bare = _NUMBERING_PREFIX.sub("", needle).strip()
    for section in sections:
        if _NUMBERING_PREFIX.sub("", section.title.strip().lower()).strip() == bare and bare:
            return section
    for section in sections:
        if needle and needle in section.title.strip().lower():
            return section
    return None


def _slice_with_note(text: str, offset: int, limit: int, *, base_offset: int = 0) -> str:
    """取 [offset, offset+limit) 区间并标注剩余量，让模型知道还能继续读。"""
    chunk = text[offset : offset + limit]
    consumed = offset + len(chunk)
    if consumed >= len(text):
        return chunk
    return (
        f"{chunk}\n\n…（已返回 {len(chunk)} 字符，剩余 {len(text) - consumed} 字符；"
        f"用 offset={base_offset + consumed} 继续）"
    )


def _clamp_chars(raw: Any, default: int) -> int:
    try:
        parsed = int(raw)
    except (TypeError, ValueError):
        return default
    return max(200, min(parsed, _MAX_SECTION_CHARS))


def _clamp_offset(raw: Any) -> int:
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 0


def _extract_text(raw: bytes, file_type: str) -> str:
    file_type = (file_type or "").lstrip(".").lower()
    if DEFAULT_CATALOG.is_image(file_type):
        # 图片无法作为文本读取。不返回乱码，明确告知模型此工具读不了图片，
        # 让它据此向用户说明或另作处理（图片本身已随消息原生发送）。
        return (
            f"{_ERROR_PREFIX} 该附件是图片，document.read_attachment 只能读取文档文本，"
            "无法解析图片内容。图片已随消息原生发送；若你无法查看，"
            "请直接向用户说明当前模型无法查看该图片。"
        )
    if file_type in {"txt", "md", ""}:
        return raw.decode("utf-8", errors="replace")
    if file_type == "pdf":
        return _extract_pdf_text(raw)
    if file_type in {"docx", "doc"}:
        return _extract_docx_text(raw)
    return raw.decode("utf-8", errors="replace")


def _extract_pdf_text(raw: bytes) -> str:
    try:
        import io

        import pypdf  # type: ignore[import-untyped]

        reader = pypdf.PdfReader(io.BytesIO(raw))
        pages = [page.extract_text() or "" for page in reader.pages]
        return "\n\n".join(pages)
    except ImportError:
        return f"{_ERROR_PREFIX} PDF 文本提取需要安装 pypdf：uv add --optional document pypdf"
    except Exception as exc:
        return f"{_ERROR_PREFIX} PDF 解析失败：{exc}"


def _extract_docx_text(raw: bytes) -> str:
    try:
        import io

        import docx  # type: ignore[import-untyped]

        doc = docx.Document(io.BytesIO(raw))
        paragraphs = [p.text for p in doc.paragraphs if p.text.strip()]
        return "\n\n".join(paragraphs)
    except ImportError:
        return (
            f"{_ERROR_PREFIX} DOCX 文本提取需要安装 python-docx："
            "uv add --optional document python-docx"
        )
    except Exception as exc:
        return f"{_ERROR_PREFIX} DOCX 解析失败：{exc}"


@register_tool("document.chunk_text")
async def document_chunk_text(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """将文本切分为固定大小的块（含重叠）。"""
    del ctx
    text = str(args.get("text", ""))
    chunk_size = int(args.get("chunk_size", 500))
    overlap = int(args.get("overlap", 50))

    chunks = []
    start = 0
    while start < len(text):
        end = start + chunk_size
        chunks.append(text[start:end])
        start += chunk_size - overlap

    return json.dumps(
        {"total_chunks": len(chunks), "chunks": chunks},
        ensure_ascii=False,
    )


@register_tool("document.extract_json")
async def document_extract_json(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """从文本中提取第一个 JSON 对象或数组。"""
    del ctx
    text = str(args.get("text", ""))
    match = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", text)
    if not match:
        return json.dumps({"found": False, "result": None})
    try:
        parsed = json.loads(match.group(0))
        return json.dumps({"found": True, "result": parsed}, ensure_ascii=False)
    except json.JSONDecodeError:
        return json.dumps({"found": False, "error": "JSON 解析失败"})


# ── 文档写入工具 ──────────────────────────────────────────────────────────

# 扩展名 → (MIME, ArtifactType)。写入只支持文本类与 docx；物理位置由
# ctx.artifact_sink 决定，模型只提供展示名与内容。
_WRITE_TEXT_TYPES: dict[str, tuple[str, ArtifactType]] = {
    "md": ("text/markdown; charset=utf-8", ArtifactType.DOCUMENT),
    "markdown": ("text/markdown; charset=utf-8", ArtifactType.DOCUMENT),
    "txt": ("text/plain; charset=utf-8", ArtifactType.TEXT),
    "json": ("application/json", ArtifactType.DATA),
    "csv": ("text/csv; charset=utf-8", ArtifactType.DATA),
    "html": ("text/html; charset=utf-8", ArtifactType.DOCUMENT),
}
_DOCX_MIME = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
_PDF_MIME = "application/pdf"
_NO_SINK_NOTE = (
    "[错误] 当前运行环境未启用产物写入（AGENTOS_ARTIFACT_STORAGE_DIR 未配置），"
    "无法把内容保存为文件。请直接在回复中给出内容。"
)

# 分块写入草稿：工具调用之间不共享执行器实例，草稿只能挂在模块级。
# 键包含租户/会话/任务，避免不同任务之间串稿；进程重启后草稿丢失，
# finalize 会返回明确错误，模型据此重新开始。
_MAX_DRAFT_CHARS = 200_000
_MAX_DRAFTS = 8
# 建议的单次追加长度，写进工具描述：一次调用塞整篇文档正是事件膨胀的来源。
DRAFT_CHUNK_HINT_CHARS = 3000


class _Draft:
    __slots__ = ("chars", "display_name", "parts")

    def __init__(self, display_name: str) -> None:
        self.display_name = display_name
        self.parts: list[str] = []
        self.chars = 0


_drafts: dict[tuple[str, str, str, str], _Draft] = {}


def _draft_key(ctx: ToolInvocationContext, draft_id: str) -> tuple[str, str, str, str]:
    return (ctx.tenant_id, ctx.session_id or "", ctx.task_id or "", draft_id)


def _register_draft(ctx: ToolInvocationContext, draft: _Draft) -> str:
    """登记草稿并返回 draft_id；超出容量时淘汰最早的一份。"""
    draft_id = uuid_mod.uuid4().hex
    while len(_drafts) >= _MAX_DRAFTS:
        _drafts.pop(next(iter(_drafts)))
    _drafts[_draft_key(ctx, draft_id)] = draft
    return draft_id


async def _write_document(
    *, display_name: str, text: str, title: str, ctx: ToolInvocationContext
) -> str:
    """按扩展名渲染并写入产物；模型只提交展示名与正文。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    extension = display_name.rpartition(".")[2].lower() if "." in display_name else ""
    if extension == "docx":
        try:
            # python-docx 生成是同步 CPU 重活，offload 到线程池避免阻塞事件循环。
            payload = await run_blocking(lambda: _build_docx(text, title=title))
        except ImportError:
            return (
                "[错误] 当前环境缺少 python-docx，无法生成 .docx；"
                "请改用 document.write_text 写 .md。"
            )
        except Exception as exc:
            return f"[错误] 生成 .docx 失败：{exc}"
        return await _save_artifact(ctx, display_name, payload, _DOCX_MIME, ArtifactType.DOCUMENT)
    if extension == "pdf":
        try:
            # reportlab 渲染是同步 CPU 重活，offload 到线程池避免阻塞事件循环。
            payload = await run_blocking(lambda: _build_pdf(text, title=title))
        except ImportError:
            return (
                "[错误] 当前环境缺少 reportlab，无法生成 .pdf；"
                "请改用 document.write_docx 或 document.write_text。"
            )
        except Exception as exc:
            return f"[错误] 生成 .pdf 失败：{exc}"
        return await _save_artifact(ctx, display_name, payload, _PDF_MIME, ArtifactType.DOCUMENT)
    mime_type, artifact_type = _WRITE_TEXT_TYPES.get(
        extension, ("text/plain; charset=utf-8", ArtifactType.TEXT)
    )
    return await _save_artifact(ctx, display_name, text.encode("utf-8"), mime_type, artifact_type)


async def _save_artifact(
    ctx: ToolInvocationContext,
    display_name: str,
    payload: bytes,
    mime_type: str,
    artifact_type: ArtifactType,
) -> str:
    sink = ctx.artifact_sink
    if sink is None:
        return _NO_SINK_NOTE
    try:
        written = await sink.write(
            display_name=display_name,
            content=payload,
            mime_type=mime_type,
            artifact_type=artifact_type,
        )
    except Exception as exc:  # 需给模型可读原因，便于它告知用户而非静默失败
        return f"[错误] 写入文件失败：{exc}"
    return _written_artifact_result(written)


@register_tool("document.write_start")
async def document_write_start(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """开始一份分块写入的文档草稿，返回 draft_id。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    display_name = str(args.get("display_name", "")).strip()
    if not display_name:
        return "[错误] 缺少 display_name（含扩展名，如 方案.md）。"
    draft = _Draft(display_name)
    first = str(args.get("content", ""))
    if first:
        draft.parts.append(first)
        draft.chars = len(first)
    draft_id = _register_draft(ctx, draft)
    return json.dumps(
        {
            "draft_id": draft_id,
            "display_name": display_name,
            "chars": draft.chars,
            "note": (
                "用 document.write_append 追加后续内容"
                f"（每段建议不超过 {DRAFT_CHUNK_HINT_CHARS} 字符），"
                "写完调用 document.write_finalize 生成文件。"
            ),
        },
        ensure_ascii=False,
    )


@register_tool("document.write_append")
async def document_write_append(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """向草稿追加一段内容；返回累计字符数。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    draft_id = str(args.get("draft_id", "")).strip()
    if not draft_id:
        return "[错误] 缺少 draft_id；请先调用 document.write_start。"
    draft = _drafts.get(_draft_key(ctx, draft_id))
    if draft is None:
        return (
            f"[错误] 草稿不存在或已结束（draft_id={draft_id}）。"
            "请重新调用 document.write_start 开始。"
        )
    chunk = str(args.get("content", ""))
    if not chunk:
        return "[错误] content 为空，未追加。"
    if draft.chars + len(chunk) > _MAX_DRAFT_CHARS:
        return (
            f"[错误] 草稿总长将超过上限 {_MAX_DRAFT_CHARS} 字符。"
            "请精简内容，或先 finalize 生成文件后另起一份。"
        )
    draft.parts.append(chunk)
    draft.chars += len(chunk)
    return json.dumps(
        {
            "draft_id": draft_id,
            "chars": draft.chars,
            "note": "继续 write_append，或调用 document.write_finalize 结束。",
        },
        ensure_ascii=False,
    )


@register_tool("document.write_finalize")
async def document_write_finalize(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """结束草稿并把累计内容写成正式产物。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    draft_id = str(args.get("draft_id", "")).strip()
    if not draft_id:
        return "[错误] 缺少 draft_id；请先调用 document.write_start。"
    draft = _drafts.pop(_draft_key(ctx, draft_id), None)
    if draft is None:
        return (
            f"[错误] 草稿不存在或已结束（draft_id={draft_id}）。"
            "请重新调用 document.write_start 开始。"
        )
    text = "".join(draft.parts)
    if not text.strip():
        return "[错误] 草稿为空，未写入文件。"
    return await _write_document(
        display_name=draft.display_name,
        text=text,
        title=str(args.get("title", "")).strip(),
        ctx=ctx,
    )


@register_tool("document.write_text")
async def document_write_text(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """把模型生成的文本保存为任务产物（md/txt/json/csv/html）。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    content = str(args.get("content", ""))
    if not content.strip():
        return "[错误] content 为空，未写入文件。"
    display_name = str(args.get("display_name", "")).strip() or "artifact.md"
    return await _write_document(
        display_name=display_name,
        text=content,
        title=str(args.get("title", "")).strip(),
        ctx=ctx,
    )


@register_tool("document.write_docx")
async def document_write_docx(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """把模型生成的 Markdown 风格文本保存为 .docx 文档。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    content = str(args.get("content", ""))
    if not content.strip():
        return "[错误] content 为空，未写入文件。"
    display_name = str(args.get("display_name", "")).strip() or "artifact.docx"
    if not display_name.lower().endswith(".docx"):
        display_name += ".docx"
    return await _write_document(
        display_name=display_name,
        text=content,
        title=str(args.get("title", "")).strip(),
        ctx=ctx,
    )


@register_tool("document.write_pdf")
async def document_write_pdf(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """把模型生成的 Markdown 风格文本渲染为 .pdf 文档。"""
    if ctx.artifact_sink is None:
        return _NO_SINK_NOTE
    content = str(args.get("content", ""))
    if not content.strip():
        return "[错误] content 为空，未写入文件。"
    display_name = str(args.get("display_name", "")).strip() or "artifact.pdf"
    if not display_name.lower().endswith(".pdf"):
        display_name += ".pdf"
    return await _write_document(
        display_name=display_name,
        text=content,
        title=str(args.get("title", "")).strip(),
        ctx=ctx,
    )


def _written_artifact_result(written: WrittenArtifact) -> str:
    return json.dumps(
        {
            "saved": True,
            "artifact_id": written.artifact_id,
            "display_name": written.display_name,
            "mime_type": written.mime_type,
            "size_bytes": written.size_bytes,
            "note": "文件已生成，用户可在会话中点击预览或下载；无需在回复里重复全文。",
        },
        ensure_ascii=False,
    )


def _build_docx(markdown_text: str, *, title: str = "") -> bytes:
    """把简化的 Markdown 行转换为 docx 段落（标题/列表/普通段落）。"""
    import io

    import docx

    document = docx.Document()
    if title:
        document.add_heading(title, level=0)
    in_code_block = False
    for raw_line in markdown_text.splitlines():
        line = raw_line.rstrip()
        stripped = line.strip()
        if stripped.startswith("```"):
            in_code_block = not in_code_block
            if stripped[3:].strip():
                document.add_paragraph(stripped[3:].strip(), style="Intense Quote")
            continue
        if in_code_block:
            document.add_paragraph(line, style="No Spacing")
        elif not stripped:
            continue
        elif stripped.startswith("#"):
            level = len(stripped) - len(stripped.lstrip("#"))
            document.add_heading(stripped[level:].strip(), level=min(level, 4))
        elif stripped.startswith(("- ", "* ", "+ ")):
            document.add_paragraph(stripped[2:].strip(), style="List Bullet")
        elif re.match(r"^\d+[.)]\s+", stripped):
            document.add_paragraph(re.sub(r"^\d+[.)]\s+", "", stripped), style="List Number")
        else:
            document.add_paragraph(_strip_inline_markdown(stripped))
    buffer = io.BytesIO()
    document.save(buffer)
    return buffer.getvalue()


def _build_pdf(markdown_text: str, *, title: str = "") -> bytes:
    """把简化的 Markdown 行渲染为 PDF（reportlab + 中文字体注册）。

    中文字体优先取 Windows 自带的微软雅黑（msyh.ttc），失败时回落到
    reportlab 内置 CID 字体 STSong-Light（无需字体文件，中文可显示但
    无粗体变体）。两者都不可用时抛 ValueError，由调用方转成模型可读错误。
    """
    import io

    from reportlab.lib.pagesizes import A4  # type: ignore[import-untyped]
    from reportlab.lib.styles import ParagraphStyle  # type: ignore[import-untyped]
    from reportlab.lib.units import mm  # type: ignore[import-untyped]
    from reportlab.pdfbase import pdfmetrics  # type: ignore[import-untyped]
    from reportlab.pdfbase.cidfonts import UnicodeCIDFont  # type: ignore[import-untyped]
    from reportlab.pdfbase.ttfonts import TTFont  # type: ignore[import-untyped]
    from reportlab.platypus import (  # type: ignore[import-untyped]
        Paragraph,
        SimpleDocTemplate,
        Spacer,
    )

    font_name, bold_font = _register_pdf_cjk_font(pdfmetrics, TTFont, UnicodeCIDFont)
    # ParagraphStyle 的字体参数是驼峰 fontName（snake_case 键会被 **kw 静默忽略，
    # 悄悄回落 Helvetica 导致中文全是 ■）。
    styles = {
        "title": ParagraphStyle(
            "title",
            fontName=bold_font,
            fontSize=20,
            leading=28,
            spaceAfter=12,
            alignment=1,
        ),
        "h1": ParagraphStyle("h1", fontName=bold_font, fontSize=16, leading=22, spaceAfter=8),
        "h2": ParagraphStyle("h2", fontName=bold_font, fontSize=14, leading=20, spaceAfter=6),
        "h3": ParagraphStyle("h3", fontName=bold_font, fontSize=12, leading=18, spaceAfter=4),
        "body": ParagraphStyle("body", fontName=font_name, fontSize=10.5, leading=16, spaceAfter=6),
        "bullet": ParagraphStyle(
            "bullet",
            fontName=font_name,
            fontSize=10.5,
            leading=16,
            spaceAfter=6,
            leftIndent=14,
            bulletIndent=4,
        ),
        # 代码块也用中文字体：等宽字体无 CJK 字形，中文会渲染成方块。
        "code": ParagraphStyle(
            "code",
            fontName=font_name,
            fontSize=9,
            leading=13,
            leftIndent=10,
            spaceAfter=2,
            spaceBefore=2,
        ),
    }

    buffer = io.BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=A4,
        leftMargin=18 * mm,
        rightMargin=18 * mm,
        topMargin=20 * mm,
        bottomMargin=20 * mm,
        title=title or _first_line_title(markdown_text),
    )
    story: list[Paragraph] = []
    if title:
        story.append(Paragraph(_escape_pdf_text(title), styles["title"]))
        story.append(Spacer(1, 6))
    in_code_block = False
    for raw_line in markdown_text.splitlines():
        line = raw_line.rstrip()
        stripped = line.strip()
        if stripped.startswith("```"):
            in_code_block = not in_code_block
            continue
        if in_code_block:
            story.append(Paragraph(_escape_pdf_text(line or " ") or "&nbsp;", styles["code"]))
        elif not stripped:
            continue
        elif stripped.startswith("#"):
            level = len(stripped) - len(stripped.lstrip("#"))
            style = styles[f"h{min(level, 3)}"]
            story.append(Paragraph(_escape_pdf_text(stripped[level:].strip()), style))
        elif stripped.startswith(("- ", "* ", "+ ")):
            text = _escape_pdf_text(_strip_inline_markdown(stripped[2:].strip()))
            story.append(Paragraph(f"•&nbsp;&nbsp;{text}", styles["bullet"]))
        elif re.match(r"^\d+[.)]\s+", stripped):
            match = re.match(r"^(\d+)[.)]\s+", stripped)
            assert match is not None  # 上面的 elif 已确认匹配
            text = _escape_pdf_text(_strip_inline_markdown(re.sub(r"^\d+[.)]\s+", "", stripped)))
            story.append(Paragraph(f"{match.group(1)}.&nbsp;&nbsp;{text}", styles["bullet"]))
        else:
            text = _escape_pdf_text(_strip_inline_markdown(stripped))
            story.append(Paragraph(text, styles["body"]))
    doc.build(story)
    return buffer.getvalue()


def _first_line_title(markdown_text: str) -> str:
    """从正文首行提取一个安全的 PDF 文档元数据标题。"""
    for raw_line in markdown_text.splitlines():
        stripped = raw_line.strip()
        if stripped:
            return _strip_inline_markdown(stripped.lstrip("#").strip())[:60]
    return "文档"


# Windows 常见中文字体路径（按优先级）。优先纯 TTF：TTC 集合字体的字形
# 索引在 reportlab 里映射易错（提取文本变 ■）；都不存在时回落 CID 字体。
_CJK_FONT_CANDIDATES = [
    ("simhei", r"C:\Windows\Fonts\simhei.ttf"),
    ("simkai", r"C:\Windows\Fonts\simkai.ttf"),
    ("simfang", r"C:\Windows\Fonts\simfang.ttf"),
    ("msyh", r"C:\Windows\Fonts\msyh.ttc"),
    ("simsun", r"C:\Windows\Fonts\simsun.ttc"),
]


def _register_pdf_cjk_font(pdfmetrics: Any, ttfont_cls: Any, cidfont_cls: Any) -> tuple[str, str]:
    """注册一个可显示中文的字体，返回（正文, 强调）字体名。

    优先注册系统 TTF/TTC 字体（有真实粗体渲染）；失败时注册 reportlab
    内置的 STSong-Light CID 字体（无需字体文件）。同一进程内幂等：
    已注册过的名字直接复用。
    """
    import os

    for font_name, path in _CJK_FONT_CANDIDATES:
        if not os.path.exists(path):
            continue
        try:
            pdfmetrics.registerFont(ttfont_cls(font_name, path))
            bold = f"{font_name}-bold"
            try:
                pdfmetrics.registerFont(ttfont_cls(bold, path))
                return font_name, bold
            except Exception:
                # TTC 集合字体注册粗体变体可能失败；正文用同一字体加依赖渲染引擎合成加粗。
                return font_name, font_name
        except Exception:
            continue
    pdfmetrics.registerFont(cidfont_cls("STSong-Light", "Adobe-GB1"))
    return "STSong-Light", "STSong-Light"


def _escape_pdf_text(text: str) -> str:
    """转义 reportlab 段落里的 XML 特殊字符，保留原有空格语义。"""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _strip_inline_markdown(text: str) -> str:
    text = re.sub(r"\*\*([^*]+)\*\*", r"\1", text)
    text = re.sub(r"\*([^*]+)\*", r"\1", text)
    text = re.sub(r"`([^`]+)`", r"\1", text)
    return re.sub(r"\[([^\]]+)\]\([^\)]+\)", r"\1", text)


# ── 文本处理工具 ──────────────────────────────────────────────────────────


@register_tool("text.truncate")
async def text_truncate(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """截断文本到指定字符数，在句子边界处截断。"""
    del ctx
    text = str(args.get("text", ""))
    max_chars = int(args.get("max_chars", 500))
    if len(text) <= max_chars:
        return text
    # 尝试在句子边界截断
    truncated = text[:max_chars]
    last_period = max(
        truncated.rfind("。"), truncated.rfind("."), truncated.rfind("！"), truncated.rfind("!")
    )
    if last_period > max_chars * 0.7:
        return truncated[: last_period + 1]
    return truncated + "..."


@register_tool("text.format_json")
async def text_format_json(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """美化格式化 JSON 字符串。"""
    del ctx
    json_str = str(args.get("json_str", ""))
    try:
        parsed = json.loads(json_str)
        return json.dumps(parsed, ensure_ascii=False, indent=2)
    except json.JSONDecodeError as exc:
        return f"[JSON 格式错误：{exc}]"


@register_tool("text.markdown_to_text")
async def text_markdown_to_text(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """将 Markdown 转换为纯文本（去除格式符号）。"""
    del ctx
    text = str(args.get("markdown", ""))
    # 移除标题符号
    text = re.sub(r"^#{1,6}\s+", "", text, flags=re.MULTILINE)
    # 移除加粗/斜体
    text = re.sub(r"\*{1,3}([^*]+)\*{1,3}", r"\1", text)
    text = re.sub(r"_{1,3}([^_]+)_{1,3}", r"\1", text)
    # 移除代码块
    text = re.sub(r"```[\s\S]*?```", "[代码块]", text)
    text = re.sub(r"`([^`]+)`", r"\1", text)
    # 移除链接，保留文字
    text = re.sub(r"\[([^\]]+)\]\([^\)]+\)", r"\1", text)
    # 移除图片
    text = re.sub(r"!\[([^\]]*)\]\([^\)]+\)", r"[图片:\1]", text)
    # 压缩多余空行
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


# ── 系统工具 ──────────────────────────────────────────────────────────────


@register_tool("system.current_time")
async def system_current_time(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """返回当前时间（ISO 8601 格式）。"""
    del ctx
    tz_name = str(args.get("timezone", "UTC"))
    now = datetime.now(UTC)
    if tz_name != "UTC":
        try:
            from zoneinfo import ZoneInfo

            now = now.astimezone(ZoneInfo(tz_name))
        except Exception:
            pass
    return json.dumps({"iso8601": now.isoformat(), "timezone": tz_name})


@register_tool("system.generate_uuid")
async def system_generate_uuid(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """生成一个新的 UUID v4。"""
    del args, ctx
    return str(uuid_mod.uuid4())


@register_tool("system.base64_encode")
async def system_base64_encode(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """将文本编码为 base64。"""
    del ctx
    text = str(args.get("text", ""))
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


@register_tool("system.base64_decode")
async def system_base64_decode(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """将 base64 解码为 UTF-8 文本。"""
    del ctx
    encoded = str(args.get("encoded", ""))
    try:
        return base64.b64decode(encoded).decode("utf-8")
    except Exception as exc:
        return f"[base64 解码失败：{exc}]"


def register_all_builtin_tools() -> None:
    """触发所有 @register_tool 装饰器的注册（模块导入时已执行，此函数幂等）。"""
    pass  # 模块级 @register_tool 在 import 时已经注册完毕


# ── durable 预检哨兵 ────────────────────────────────────────────────────────
# 不是租户业务工具：只被 Loop 的 _precheck_tool_gates 调用，用于复用
# AuthorizedToolExecutor 的全部闸序（范围/主体/授权/策略/配额/审批），
# 闸通过后在 endpoint 分派阶段抛 _DurablePrecheckPassed 短路——真实工具
# 不会被它执行，副作用零发生。异常类型经字符串注入避免 infra→runtime 反向依赖。

@register_tool("__agentos_durable_precheck__")
async def _durable_precheck_sentinel(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """durable 预检哨兵：闸通过即抛运行时约定的哨兵异常类。

    Loop 侧把 _DurablePrecheckPassed 以模块路径字符串传入本注册表约定：
    哨兵直接 raise RuntimeError，由 Loop 用类型匹配兜底——为避免跨层 import，
    这里抛出的异常由 Loop 按哨兵协议识别（任何从哨兵逃出的异常都表示预检
    通过且未执行真实工具）。
    """
    del args, ctx
    from agentos.runtime._precheck_sentinel import DurablePrecheckPassed

    raise DurablePrecheckPassed("durable 预检通过，未执行任何真实工具")
