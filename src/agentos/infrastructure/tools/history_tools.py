"""AgentOS 内置历史检索工具。"""

from __future__ import annotations

import json
import uuid
from typing import Any

from agentos.application.ports.context_retriever import ContextRetrieverPort
from agentos.domain.event import AgentEvent
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

HISTORY_RETRIEVAL_TOOL: dict[str, Any] = {
    "name": "retrieve_history",
    "description": (
        "检索当前会话历史事件中的相关语义信息。\n\n"
        "仅当当前上下文（包括系统指令、Summary、Recent Tail 及已提供的工具结果）"
        "不足以回答用户问题，且缺失的信息可能存在于当前会话历史中时调用。\n\n"
        "典型场景：用户询问之前讨论过的设计、方案、决策或技术细节；引用之前提到的"
        "人、事、项目、代码、参数或结论但当前上下文无法确定；需要核实用户过去明确"
        "表达的要求、偏好、约束或决定。\n\n"
        "禁止调用：当前上下文已经包含答案；一般知识或独立问题；仅为获得更多背景、"
        "补充信息或验证明确结论；当前上下文已有足够检索结果。\n\n"
        "根据用户问题和当前上下文生成明确的语义查询，不要机械复制原话。检索结果足够"
        "时立即停止；没有找到时不得无限重试。同一问题原则上最多检索两次，第二次只能"
        "补充第一次未覆盖的明确方向。此工具仅用于历史事件语义检索，不负责事件重放、"
        "任务状态恢复、工具重新执行或历史上下文重建；结果仅作为历史参考证据。"
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "query": {
                "type": "string",
                "description": "根据缺失信息生成的明确语义检索查询",
            },
            "top_k": {
                "type": "integer",
                "minimum": 1,
                "maximum": 20,
                "default": 8,
            },
        },
        "required": ["query"],
    },
}

_retriever: ContextRetrieverPort | None = None


def set_retriever(retriever: ContextRetrieverPort | None) -> None:
    """由 Worker 装配当前进程共享的历史检索器。"""
    global _retriever
    _retriever = retriever


def _event_content(event: AgentEvent) -> str:
    payload = event.payload
    event_type = event.event_type.value
    if event_type in {"user_message", "model_response"}:
        return str(payload.get("content", ""))
    if event_type == "tool_result":
        return f"[tool:{payload.get('tool_name', '')}] {payload.get('output', '')}"
    if event_type == "tool_error":
        return f"[tool_error:{payload.get('tool_name', '')}] {payload.get('error', '')}"
    if event_type == "context_compacted":
        return str(payload.get("summary", ""))
    return json.dumps(payload, ensure_ascii=False)


@register_tool("retrieve_history")
async def retrieve_history(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """按模型提供的语义查询检索当前会话历史。"""
    query = str(args.get("query", "")).strip()
    if not query:
        return "[历史检索失败] query 不能为空。"
    if _retriever is None or not ctx.session_id:
        return "[历史检索不可用] 当前进程或调用没有配置历史检索器。"
    try:
        top_k = max(1, min(int(args.get("top_k", 8)), 20))
        session_id = uuid.UUID(ctx.session_id)
    except (TypeError, ValueError):
        top_k = 8
        return "[历史检索失败] 当前会话 ID 无效。"

    events = await _retriever.retrieve(
        query=query,
        session_id=session_id,
        tenant_id=ctx.tenant_id,
        max_sequence=2**63 - 1,
        top_k=top_k,
    )
    if not events:
        return "没有在当前会话可检索的历史事件中找到相关内容。"
    return json.dumps(
        {
            "query": query,
            "events": [
                {
                    "event_id": str(event.id),
                    "sequence": event.sequence,
                    "event_type": event.event_type.value,
                    "occurred_at": event.occurred_at.isoformat(),
                    "content": _event_content(event),
                }
                for event in events
            ],
        },
        ensure_ascii=False,
    )
