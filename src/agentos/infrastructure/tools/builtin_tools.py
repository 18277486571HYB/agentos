"""内置工具函数实现：注册到 InProcessToolExecutor 的 Python 函数。

所有函数通过 @register_tool 装饰器注册，
bootstrap_builtin_plugins() 调用 register_all_builtin_tools() 后即可使用。
"""

from __future__ import annotations

import base64
import json
import re
import uuid as uuid_mod
from datetime import UTC, datetime
from typing import Any

from agentos.infrastructure.tools.inprocess_executor import register_tool


# ── 文档工具 ───────────────────────────────────────────────────────────────

@register_tool("document.read_text")
async def document_read_text(args: dict[str, Any]) -> str:
    """从 base64 编码内容读取文档文本。"""
    content_b64 = str(args.get("content_base64", ""))
    file_type = str(args.get("file_type", "txt")).lower()
    max_chars = int(args.get("max_chars", 10000))

    raw = base64.b64decode(content_b64)

    if file_type == "txt" or file_type == "md":
        text = raw.decode("utf-8", errors="replace")
    elif file_type == "pdf":
        text = _extract_pdf_text(raw)
    elif file_type == "docx":
        text = _extract_docx_text(raw)
    else:
        text = raw.decode("utf-8", errors="replace")

    if len(text) > max_chars:
        text = text[:max_chars] + f"\n...(已截断，原文 {len(text)} 字符)"
    return text


def _extract_pdf_text(raw: bytes) -> str:
    try:
        import pypdf  # type: ignore[import-untyped]
        import io
        reader = pypdf.PdfReader(io.BytesIO(raw))
        pages = [page.extract_text() or "" for page in reader.pages]
        return "\n\n".join(pages)
    except ImportError:
        return "[PDF 文本提取需要安装 pypdf：uv add pypdf]"
    except Exception as exc:
        return f"[PDF 解析失败：{exc}]"


def _extract_docx_text(raw: bytes) -> str:
    try:
        import docx  # type: ignore[import-untyped]
        import io
        doc = docx.Document(io.BytesIO(raw))
        paragraphs = [p.text for p in doc.paragraphs if p.text.strip()]
        return "\n\n".join(paragraphs)
    except ImportError:
        return "[DOCX 文本提取需要安装 python-docx：uv add python-docx]"
    except Exception as exc:
        return f"[DOCX 解析失败：{exc}]"


@register_tool("document.chunk_text")
async def document_chunk_text(args: dict[str, Any]) -> str:
    """将文本切分为固定大小的块（含重叠）。"""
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
async def document_extract_json(args: dict[str, Any]) -> str:
    """从文本中提取第一个 JSON 对象或数组。"""
    text = str(args.get("text", ""))
    match = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", text)
    if not match:
        return json.dumps({"found": False, "result": None})
    try:
        parsed = json.loads(match.group(0))
        return json.dumps({"found": True, "result": parsed}, ensure_ascii=False)
    except json.JSONDecodeError:
        return json.dumps({"found": False, "error": "JSON 解析失败"})


# ── 文本处理工具 ──────────────────────────────────────────────────────────

@register_tool("text.truncate")
async def text_truncate(args: dict[str, Any]) -> str:
    """截断文本到指定字符数，在句子边界处截断。"""
    text = str(args.get("text", ""))
    max_chars = int(args.get("max_chars", 500))
    if len(text) <= max_chars:
        return text
    # 尝试在句子边界截断
    truncated = text[:max_chars]
    last_period = max(truncated.rfind("。"), truncated.rfind("."), truncated.rfind("！"), truncated.rfind("!"))
    if last_period > max_chars * 0.7:
        return truncated[:last_period + 1]
    return truncated + "..."


@register_tool("text.format_json")
async def text_format_json(args: dict[str, Any]) -> str:
    """美化格式化 JSON 字符串。"""
    json_str = str(args.get("json_str", ""))
    try:
        parsed = json.loads(json_str)
        return json.dumps(parsed, ensure_ascii=False, indent=2)
    except json.JSONDecodeError as exc:
        return f"[JSON 格式错误：{exc}]"


@register_tool("text.markdown_to_text")
async def text_markdown_to_text(args: dict[str, Any]) -> str:
    """将 Markdown 转换为纯文本（去除格式符号）。"""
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
async def system_current_time(args: dict[str, Any]) -> str:
    """返回当前时间（ISO 8601 格式）。"""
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
async def system_generate_uuid(args: dict[str, Any]) -> str:
    """生成一个新的 UUID v4。"""
    return str(uuid_mod.uuid4())


@register_tool("system.base64_encode")
async def system_base64_encode(args: dict[str, Any]) -> str:
    """将文本编码为 base64。"""
    text = str(args.get("text", ""))
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


@register_tool("system.base64_decode")
async def system_base64_decode(args: dict[str, Any]) -> str:
    """将 base64 解码为 UTF-8 文本。"""
    encoded = str(args.get("encoded", ""))
    try:
        return base64.b64decode(encoded).decode("utf-8")
    except Exception as exc:
        return f"[base64 解码失败：{exc}]"


def register_all_builtin_tools() -> None:
    """触发所有 @register_tool 装饰器的注册（模块导入时已执行，此函数幂等）。"""
    pass  # 模块级 @register_tool 在 import 时已经注册完毕
