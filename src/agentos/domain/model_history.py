"""结构化消息的协议校验、原子分组和循环诊断；只依赖领域类型。"""

from __future__ import annotations

import hashlib
import json
import math
import struct
from dataclasses import dataclass

from agentos.domain.loop import MessageRole, ModelMessage, ModelResponse

# 保守估算用：一个 ASCII 字符平均不到一个 token，但按 3 字符/token 估算
# 会让预算提前触发压缩而不是越过窗口；宁可早压，不可超窗。
_ASCII_CHARS_PER_TOKEN = 3
# 图片分块估算参数（对齐主流多模态视觉模型高分切片保守口径）。
_IMAGE_BASE_TOKENS = 85
_IMAGE_TOKENS_PER_TILE = 170
_IMAGE_TILE_SIZE = 512
_IMAGE_FALLBACK_TOKENS = 1024
_IMAGE_MIN_TOKENS = 256
_IMAGE_MAX_TOKENS = 2048
# CJK 字符在主流分词器里通常各自占一个或更多 token，按 1:1 计并单独统计。
_CJK_RANGES: tuple[tuple[str, str], ...] = (
    ("　", "〿"),  # CJK 标点
    ("぀", "ヿ"),  # 日文假名
    ("㐀", "䶿"),  # CJK 扩展 A
    ("一", "鿿"),  # CJK 基本区
    ("가", "힯"),  # 韩文
    ("豈", "﫿"),  # CJK 兼容区
    ("＀", "￯"),  # 全角标点与字母
)


def is_cjk_char(char: str) -> bool:
    """判断单个字符是否属于 CJK 区间（按 1 字符 1 token 估算的依据）。"""
    return any(low <= char <= high for low, high in _CJK_RANGES)


def estimate_tokens(text: str) -> int:
    """保守估算文本的 token 数；中文按字符计，其余按 3 字符/token。"""
    if not text:
        return 0
    cjk = 0
    for char in text:
        if is_cjk_char(char):
            cjk += 1
    other = len(text) - cjk
    return cjk + (other + _ASCII_CHARS_PER_TOKEN - 1) // _ASCII_CHARS_PER_TOKEN


def message_tokens(message: ModelMessage) -> int:
    """单条消息的 token 估算：正文、推理、工具名、ID 与参数都计入。"""
    total = estimate_tokens(message.content) + estimate_tokens(message.reasoning_content or "")
    for call in message.tool_calls:
        total += (
            estimate_tokens(call.arguments_text())
            + estimate_tokens(call.id)
            + estimate_tokens(call.tool_name)
        )
    return total


def messages_tokens(messages: list[ModelMessage] | tuple[ModelMessage, ...]) -> int:
    """一组消息的 token 估算。"""
    return sum(message_tokens(message) for message in messages)


def _probe_image_dimensions(content: bytes) -> tuple[int, int] | None:
    """纯标准库解析 PNG / GIF / JPEG / WebP 头部像素宽高；无法识别时返回 None。"""
    if len(content) < 16:
        return None
    # PNG：8 字节签名 + 4 字节长度 + IHDR + 宽高各 4 字节大端
    if content.startswith(b"\x89PNG\r\n\x1a\n") and len(content) >= 24:
        width, height = struct.unpack(">II", content[16:24])
        return (width, height) if width > 0 and height > 0 else None
    # GIF87a / GIF89a：偏移 6 起宽高各 2 字节小端
    if content[:6] in (b"GIF87a", b"GIF89a") and len(content) >= 10:
        width, height = struct.unpack("<HH", content[6:10])
        return (width, height) if width > 0 and height > 0 else None
    # WebP：RIFF....WEBP + VP8 / VP8L / VP8X
    if content[:4] == b"RIFF" and content[8:12] == b"WEBP" and len(content) >= 30:
        chunk_type = content[12:16]
        if chunk_type == b"VP8X":
            width = 1 + int.from_bytes(content[24:27], "little")
            height = 1 + int.from_bytes(content[27:30], "little")
            return (width, height) if width > 0 and height > 0 else None
        if chunk_type == b"VP8 " and content[23:26] == b"\x9d\x01\x2a":
            width = struct.unpack("<H", content[26:28])[0] & 0x3FFF
            height = struct.unpack("<H", content[28:30])[0] & 0x3FFF
            return (width, height) if width > 0 and height > 0 else None
        if chunk_type == b"VP8L" and len(content) >= 25 and content[20] == 0x2F:
            bits = struct.unpack("<I", content[21:25])[0]
            width = (bits & 0x3FFF) + 1
            height = ((bits >> 14) & 0x3FFF) + 1
            return (width, height) if width > 0 and height > 0 else None
    # JPEG：扫描 SOF 标记读取高度与宽度
    if content.startswith(b"\xff\xd8"):
        pos = 2
        total = len(content)
        while pos + 4 <= total:
            if content[pos] != 0xFF:
                pos += 1
                continue
            while pos < total and content[pos] == 0xFF:
                pos += 1
            if pos >= total:
                break
            marker = content[pos]
            pos += 1
            if marker in (0xD8, 0xD9, 0x01) or 0xD0 <= marker <= 0xD7:
                continue
            if pos + 2 > total:
                break
            seg_len = struct.unpack(">H", content[pos : pos + 2])[0]
            if seg_len < 2 or pos + seg_len > total:
                break
            if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB):
                if pos + 7 <= total:
                    height, width = struct.unpack(">HH", content[pos + 3 : pos + 7])
                    return (width, height) if width > 0 and height > 0 else None
                break
            pos += seg_len
    return None


def estimate_image_tokens(content: bytes, *, mime_type: str = "") -> int:
    """按图片真实像素尺寸保守估算多模态视觉 Token 占用。

    解析出宽高时按主流 512x512 切片规则（先限制在 2048px、短边不超过 768px）估算；
    无法解析头部（如损坏或非常见编码）时保守回落 1024 tokens。
    """
    _ = mime_type
    if not content:
        return 0
    dims = _probe_image_dimensions(content)
    if dims is None:
        return _IMAGE_FALLBACK_TOKENS
    width, height = dims
    max_side = max(width, height)
    if max_side > 2048:
        scale = 2048.0 / max_side
        width = max(1, int(width * scale))
        height = max(1, int(height * scale))
    min_side = min(width, height)
    if min_side > 768:
        scale = 768.0 / min_side
        width = max(1, int(width * scale))
        height = max(1, int(height * scale))
    tiles = math.ceil(width / _IMAGE_TILE_SIZE) * math.ceil(height / _IMAGE_TILE_SIZE)
    estimated = _IMAGE_BASE_TOKENS + _IMAGE_TOKENS_PER_TILE * max(1, tiles)
    return max(_IMAGE_MIN_TOKENS, min(_IMAGE_MAX_TOKENS, estimated))


@dataclass(frozen=True, slots=True)
class ContextBudgetBreakdown:
    """单次模型调用的上下文 Token 预算全口径明细。"""

    system_tokens: int
    tools_tokens: int
    images_tokens: int
    attachment_note_tokens: int
    history_tokens: int
    input_budget_tokens: int

    @property
    def reserved_tokens(self) -> int:
        return (
            self.system_tokens
            + self.tools_tokens
            + self.images_tokens
            + self.attachment_note_tokens
        )

    @property
    def total_tokens(self) -> int:
        return self.reserved_tokens + self.history_tokens

    @property
    def remaining_tokens(self) -> int:
        return max(0, self.input_budget_tokens - self.total_tokens)


def message_groups(messages: list[ModelMessage]) -> list[list[ModelMessage]]:
    """仅返回完整的协议组；旧版孤立结果和未完成历史组不传给模型。

    当前执行中缺失的结果必须由 Runner 在调用前恢复；这里不伪造结果，
    也不从工具输出反推已经丢失的调用参数。
    """
    groups: list[list[ModelMessage]] = []
    index = 0
    while index < len(messages):
        message = messages[index]
        index += 1
        if message.role == MessageRole.TOOL:
            continue
        if not message.tool_calls:
            groups.append([message])
            continue
        ids = [call.id for call in message.tool_calls]
        results: dict[str, ModelMessage] = {}
        while index < len(messages) and messages[index].role == MessageRole.TOOL:
            result = messages[index]
            if result.tool_call_id in ids:
                results.setdefault(str(result.tool_call_id), result)
            index += 1
        if len(set(ids)) == len(ids) and all(call_id in results for call_id in ids):
            groups.append([message, *[results[call_id] for call_id in ids]])
    return groups


def validate_history(messages: list[ModelMessage], *, allow_pending_tail: bool = False) -> None:
    """拒绝孤立结果、重复 ID 和不完整的 assistant/tool 配对。

    ``allow_pending_tail=True`` 时允许历史末尾存在尚未落账的工具调用：
    这是 Worker 崩溃恢复的正常中间态，Runner 会先补执行再推理。除此之外
    任何不完整的工具组都意味着事实源里已经丢了配对，必须显式失败，而不是
    悄悄把半组消息扔掉。
    """
    pending: set[str] = set()
    for message in messages:
        if message.role == MessageRole.TOOL:
            if not message.tool_call_id or message.tool_call_id not in pending:
                raise ValueError("orphan or duplicate tool result")
            pending.remove(message.tool_call_id)
            continue
        if pending:
            raise ValueError("missing tool results before next message")
        if message.tool_calls:
            if message.role != MessageRole.ASSISTANT:
                raise ValueError("only assistant messages may declare tool calls")
            ids = [call.id for call in message.tool_calls]
            if any(not call_id for call_id in ids) or len(set(ids)) != len(ids):
                raise ValueError("invalid or duplicate tool call ids")
            pending.update(ids)
    if pending and not allow_pending_tail:
        raise ValueError("missing tool results at end of history")


@dataclass
class ToolLoopDiagnostics:
    """连续相同参数调用只诊断，不把合法轮询误判为失败。"""

    fingerprint: str = ""
    repetitions: int = 0

    def observe(self, response: ModelResponse) -> int:
        normalized = sorted(
            json.dumps([call.tool_name, call.args], sort_keys=True, ensure_ascii=False)
            for call in response.tool_calls
        )
        fingerprint = hashlib.sha256(json.dumps(normalized).encode()).hexdigest()
        self.repetitions = self.repetitions + 1 if fingerprint == self.fingerprint else 1
        self.fingerprint = fingerprint
        return self.repetitions
