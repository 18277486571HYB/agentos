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
from typing import Any

from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.artifact import ArtifactType
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext, WrittenArtifact

_ATTACHMENT_ONLY_NOTE = (
    "[错误] 该版本 document.read_text 不再接受 content_base64。"
    "请在消息的附件清单中找到 attachment_id，改用 document.read_attachment 工具，"
    "参数为 {'attachment_id': '<附件ID>', 'max_chars': 20000}。"
)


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
    max_chars = int(args.get("max_chars", 20000))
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

    text = _extract_text(resolved.content, resolved.extension)
    if len(text) > max_chars:
        text = text[:max_chars] + f"\n...(已截断，原文 {len(text)} 字符)"
    return text


def _extract_text(raw: bytes, file_type: str) -> str:
    file_type = (file_type or "").lstrip(".").lower()
    if DEFAULT_CATALOG.is_image(file_type):
        # 图片无法作为文本读取。不返回乱码，明确告知模型此工具读不了图片，
        # 让它据此向用户说明或另作处理（图片本身已随消息原生发送）。
        return (
            "[错误] 该附件是图片，document.read_attachment 只能读取文档文本，无法解析图片内容。"
            "图片已随消息原生发送；若你无法查看，请直接向用户说明当前模型无法查看该图片。"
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
        return "[PDF 文本提取需要安装 pypdf：uv add --optional document pypdf]"
    except Exception as exc:
        return f"[PDF 解析失败：{exc}]"


def _extract_docx_text(raw: bytes) -> str:
    try:
        import io

        import docx  # type: ignore[import-untyped]

        doc = docx.Document(io.BytesIO(raw))
        paragraphs = [p.text for p in doc.paragraphs if p.text.strip()]
        return "\n\n".join(paragraphs)
    except ImportError:
        return "[DOCX 文本提取需要安装 python-docx：uv add --optional document python-docx]"
    except Exception as exc:
        return f"[DOCX 解析失败：{exc}]"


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
_NO_SINK_NOTE = (
    "[错误] 当前运行环境未启用产物写入（AGENTOS_ARTIFACT_STORAGE_DIR 未配置），"
    "无法把内容保存为文件。请直接在回复中给出内容。"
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
    extension = display_name.rpartition(".")[2].lower() if "." in display_name else ""
    mime_type, artifact_type = _WRITE_TEXT_TYPES.get(
        extension, ("text/plain; charset=utf-8", ArtifactType.TEXT)
    )
    try:
        written = await ctx.artifact_sink.write(
            display_name=display_name,
            content=content.encode("utf-8"),
            mime_type=mime_type,
            artifact_type=artifact_type,
        )
    except Exception as exc:  # 需给模型可读原因，便于它告知用户而非静默失败
        return f"[错误] 写入文件失败：{exc}"
    return _written_artifact_result(written)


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
    title = str(args.get("title", "")).strip()
    try:
        payload = _build_docx(content, title=title)
    except ImportError:
        return (
            "[错误] 当前环境缺少 python-docx，无法生成 .docx；"
            "请改用 document.write_text 写 .md。"
        )
    except Exception as exc:
        return f"[错误] 生成 .docx 失败：{exc}"
    try:
        written = await ctx.artifact_sink.write(
            display_name=display_name,
            content=payload,
            mime_type=_DOCX_MIME,
            artifact_type=ArtifactType.DOCUMENT,
        )
    except Exception as exc:
        return f"[错误] 写入文件失败：{exc}"
    return _written_artifact_result(written)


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
