"""事件可检索正文的提取口径。

ES 索引与 Chunker 共用同一份内容提取逻辑，避免「索引的文本」与「切分的
文本」出现口径漂移——否则 Chunk 偏移无法对回被索引的正文。
"""

from __future__ import annotations

from agentos.domain.event import AgentEvent

# 需要进入 Chunker 的事件类型：有自然语言正文的交互与工具输出。
# CONTEXT_COMPACTED 的摘要作为独立 Summary 文档检索，不参与切分。
CHUNKABLE_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "user_message",
        "model_response",
        "tool_result",
        "tool_error",
    }
)


def extract_event_content(event: AgentEvent) -> str:
    """从事件 payload 中提取可检索文本；无文本的生命周期事件返回空串。"""
    payload = event.payload
    etype = event.event_type.value
    if etype == "context_compacted":
        return str(payload.get("summary", ""))
    if etype in {"user_message", "model_response"}:
        return str(payload.get("content", ""))
    if etype == "tool_result":
        tool_name = payload.get("tool_name", "")
        output = payload.get("output", "")
        return f"[tool:{tool_name}] {output}"
    if etype == "tool_error":
        tool_name = payload.get("tool_name", "")
        error = payload.get("error", "")
        return f"[tool_error:{tool_name}] {error}"
    return ""
