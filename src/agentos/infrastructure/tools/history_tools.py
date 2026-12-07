"""AgentOS 内置历史检索工具。"""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING, Any

from agentos.application.ports.context_retriever import ContextRetrieverPort
from agentos.application.ports.history_search import HistorySearchError, HistorySearchPort
from agentos.domain.event import AgentEvent
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

if TYPE_CHECKING:
    from agentos.infrastructure.elasticsearch.history_chain_reader import HistoryChainReader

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


HISTORY_SEARCH_TOOL: dict[str, Any] = {
    "name": "history.search",
    "description": (
        "语义检索当前会话的历史 Chunk，返回最相关的内容片段。\n\n"
        "当当前上下文（系统指令、Summary、最近窗口、已提供的工具结果）不足以回答，"
        "且缺失信息可能存在于本会话历史中时调用。典型场景：用户引用之前讨论过的"
        "方案、决策、参数或结论；需要核实过去明确表达的要求与约束。\n\n"
        "禁止调用：当前上下文已包含答案；一般知识或独立问题；为获得更多背景而"
        "反复检索。结果已按相关性与 Token 预算截断；返回的片段可能只是长内容的一部分，"
        "需要前后文时用 history.get_chain 按 chunk_id 展开。"
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "query": {"type": "string", "description": "明确的语义检索查询"},
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": 20,
                "default": 5,
                "description": "返回片段数量上限",
            },
        },
        "required": ["query"],
    },
}

HISTORY_CHAIN_TOOL: dict[str, Any] = {
    "name": "history.get_chain",
    "description": (
        "沿历史链展开已命中的节点，读取其前后相邻内容。\n\n"
        "chain_type=chunk 时按 chunk_id 展开同一长事件内的前后 Chunk；"
        "chain_type=event 时按 event_id 展开原始事件的前后关系。"
        "用于 history.search 返回的片段不足以回答、需要阅读前后文的场景。\n\n"
        "返回节点数、展开步数与正文 Token 均有上限；超出时 truncated=true。"
        "Chunk Chain 不会跨来源事件，Event Chain 不会跨会话。"
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "chain_type": {
                "type": "string",
                "enum": ["event", "chunk"],
                "description": "链类型：event 或 chunk",
            },
            "anchor_id": {
                "type": "string",
                "description": "起始节点 ID（Chunk 用 chunk_id，事件用 event_id）",
            },
            "direction": {
                "type": "string",
                "enum": ["previous", "next", "both"],
                "default": "both",
                "description": "展开方向",
            },
            "steps": {
                "type": "integer",
                "minimum": 1,
                "maximum": 10,
                "default": 2,
                "description": "每个方向展开的节点数",
            },
        },
        "required": ["chain_type", "anchor_id"],
    },
}

_history_searcher: HistorySearchPort | None = None
_history_chain_reader: HistoryChainReader | None = None


def set_history_searcher(searcher: HistorySearchPort | None) -> None:
    """由 Worker 装配 Chunk 级历史检索器。"""
    global _history_searcher
    _history_searcher = searcher


def set_history_chain_reader(reader: HistoryChainReader | None) -> None:
    """由 Worker 装配链式读取器（ES 优先、PG 兜底）。"""
    global _history_chain_reader
    _history_chain_reader = reader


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


def _parse_session_context(ctx: ToolInvocationContext) -> tuple[str, uuid.UUID] | str:
    if not ctx.session_id:
        return "[历史检索不可用] 当前调用没有绑定会话。"
    try:
        return ctx.tenant_id, uuid.UUID(ctx.session_id)
    except (TypeError, ValueError):
        return "[历史检索失败] 当前会话 ID 无效。"


@register_tool("history.search")
async def history_search(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """按语义检索当前会话历史 Chunk；结果为临时上下文，不进入后续基础上下文。"""
    query = str(args.get("query", "")).strip()
    if not query:
        return "[历史检索失败] query 不能为空。"
    if _history_searcher is None:
        return "[历史检索不可用] 当前进程未装配历史检索器。"
    parsed = _parse_session_context(ctx)
    if isinstance(parsed, str):
        return parsed
    tenant_id, session_id = parsed
    try:
        limit = max(1, min(int(args.get("limit", 5)), 20))
    except (TypeError, ValueError):
        limit = 5

    try:
        hits = await _history_searcher.search(
            query=query,
            session_id=session_id,
            tenant_id=tenant_id,
            max_sequence=2**63 - 1,
            top_k=limit,
        )
    except HistorySearchError as exc:
        return f"[历史检索失败] {exc}"
    if not hits:
        return json.dumps(
            {"query": query, "results": [], "has_more": False, "context_policy": "ephemeral"},
            ensure_ascii=False,
        )
    return json.dumps(
        {
            "query": query,
            "results": [
                {
                    "doc_type": hit.doc_type,
                    "chunk_id": str(hit.chunk_id) if hit.chunk_id else None,
                    "source_event_id": str(hit.event_id),
                    "source_sequence": hit.source_sequence,
                    "event_type": hit.event_type,
                    "chunk_index": hit.chunk_index,
                    "prev_chunk_id": str(hit.prev_chunk_id) if hit.prev_chunk_id else None,
                    "next_chunk_id": str(hit.next_chunk_id) if hit.next_chunk_id else None,
                    "prev_event_id": str(hit.prev_event_id) if hit.prev_event_id else None,
                    "next_event_id": str(hit.next_event_id) if hit.next_event_id else None,
                    "content": hit.content,
                    "score": hit.score,
                }
                for hit in hits
            ],
            "has_more": len(hits) >= limit,
            # 工具输出本身是临时检索上下文：当轮可见，后续基础上下文与摘要排除。
            "context_policy": "ephemeral",
        },
        ensure_ascii=False,
    )


@register_tool("history.get_chain")
async def history_get_chain(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """沿 Event Chain / Chunk Chain 展开节点；结果同样是临时上下文。"""
    if _history_chain_reader is None:
        return "[历史检索不可用] 当前进程未装配链式读取器。"
    chain_type = str(args.get("chain_type", "")).strip().lower()
    if chain_type not in {"event", "chunk"}:
        return "[历史检索失败] chain_type 必须是 event 或 chunk。"
    try:
        anchor_id = uuid.UUID(str(args.get("anchor_id", "")))
    except (TypeError, ValueError):
        return "[历史检索失败] anchor_id 不是合法 UUID。"
    direction = str(args.get("direction", "both")).strip().lower() or "both"
    try:
        steps = max(1, min(int(args.get("steps", 2)), 10))
    except (TypeError, ValueError):
        steps = 2
    parsed = _parse_session_context(ctx)
    if isinstance(parsed, str):
        return parsed
    tenant_id, session_id = parsed

    try:
        result = await _history_chain_reader.get_chain(
            chain_type=chain_type,
            anchor_id=anchor_id,
            direction=direction,
            steps=steps,
            tenant_id=tenant_id,
            session_id=session_id,
        )
    except ValueError as exc:
        return f"[历史检索失败] {exc}"
    return json.dumps(
        {
            "chain_type": result.chain_type,
            "direction": result.direction,
            "anchor": _chain_node_payload(result.anchor),
            "nodes": [_chain_node_payload(node) for node in result.nodes],
            "truncated": result.truncated,
            "gaps": result.gaps,
            "fallback_used": result.fallback_used,
            "context_policy": "ephemeral",
        },
        ensure_ascii=False,
    )


def _chain_node_payload(node: Any) -> dict[str, Any] | None:
    if node is None:
        return None
    return {
        "node_id": str(node.node_id),
        "doc_type": node.doc_type,
        "source_event_id": str(node.event_id),
        "source_sequence": node.source_sequence,
        "event_type": node.event_type,
        "chunk_index": node.chunk_index,
        "prev_node_id": str(node.prev_node_id) if node.prev_node_id else None,
        "next_node_id": str(node.next_node_id) if node.next_node_id else None,
        "start_offset": node.start_offset,
        "end_offset": node.end_offset,
        "content": node.content,
    }
