"""结构化消息的协议校验、原子分组和循环诊断；只依赖领域类型。"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from agentos.domain.loop import MessageRole, ModelMessage, ModelResponse


def message_size(message: ModelMessage) -> int:
    """字符预算包含工具参数和需要回传的 reasoning，而不只计算正文。"""
    return (
        len(message.content)
        + len(message.reasoning_content or "")
        + sum(
            len(call.arguments_text()) + len(call.id) + len(call.tool_name)
            for call in message.tool_calls
        )
    )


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


def validate_history(messages: list[ModelMessage]) -> None:
    """拒绝孤立结果、重复 ID 和不完整的 assistant/tool 配对。"""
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
    if pending:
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
