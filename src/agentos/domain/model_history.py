"""结构化消息的协议校验、原子分组和循环诊断；只依赖领域类型。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from agentos.domain.loop import MessageRole, ModelMessage, ModelResponse

# 保守估算用：一个 ASCII 字符平均不到一个 token，但按 3 字符/token 估算
# 会让预算提前触发压缩而不是越过窗口；宁可早压，不可超窗。
_ASCII_CHARS_PER_TOKEN = 3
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
