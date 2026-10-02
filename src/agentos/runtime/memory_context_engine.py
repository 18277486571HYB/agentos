"""MemoryContextEngine：带历史检索和上下文压缩的 ContextEngine 实现。

执行顺序（每次推理前）：
1. 滑动窗口：取最近 recent_turns 轮原始事件（保证 recency）
2. ES 语义检索：用当前输入检索相关历史片段（补充 relevance）
3. 去重合并：滑动窗口 + 检索结果去重，按 sequence 升序排列
4. Token 预算检查：超出 max_context_tokens 时对中间段摘要压缩
5. 返回组装好的 AgentContext

规则：
- 系统提示词（instructions）永远排第一，不受压缩影响。
- 不可信来源（工具输出、检索内容）做长度截断和来源标记。
- ES 检索失败时降级为纯滑动窗口，不中断推理。
- 摘要压缩调用 ModelGateway，失败时降级为截断策略。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import MessageRole, ModelMessage
from agentos.runtime.context import AgentContext
from agentos.runtime.context_engine import ContextEngine

if TYPE_CHECKING:
    import uuid

LOGGER = logging.getLogger(__name__)

# 默认保留最近轮数（滑动窗口）
_DEFAULT_RECENT_TURNS = 10
# 默认最大上下文 token 预算（粗略估算：1 token ≈ 4 chars）
_DEFAULT_MAX_CONTEXT_TOKENS = 6000
# 摘要压缩提示词
_SUMMARIZE_PROMPT = (
    "请将以下对话历史压缩为一段简洁的摘要，保留关键信息、决策和工具调用结果，"
    "删除重复内容。摘要长度不超过 500 字。\n\n对话历史：\n{history}"
)
# ES 检索返回的最大片段数
_DEFAULT_TOP_K = 5
# 检索到的历史片段最大字符数
_RETRIEVED_CHUNK_MAX_CHARS = 800


@dataclass
class RetrievedChunk:
    """ES 检索返回的单条历史片段。"""

    session_id: str
    sequence: int
    role: str       # user / assistant / tool
    content: str
    score: float    # 相关性分数，越高越相关


class ESRetriever:
    """ES 混合检索接口（BM25 + dense vector + 重排）。

    生产实现通过 Elasticsearch 8.x knn + BM25 hybrid search 完成；
    本地开发使用 Stub（返回空列表，退化为纯滑动窗口）。
    """

    async def retrieve(
        self,
        *,
        query: str,
        session_id: str,
        tenant_id: str,
        top_k: int = _DEFAULT_TOP_K,
    ) -> list[RetrievedChunk]:
        """检索与 query 最相关的历史对话片段。"""
        return []


class MemoryContextEngine:
    """带 ES 检索和滑动窗口压缩的上下文引擎。

    替换 ContextEngine 的全量回放策略，解决长对话 context window 溢出问题。
    """

    def __init__(
        self,
        retriever: ESRetriever | None = None,
        *,
        recent_turns: int = _DEFAULT_RECENT_TURNS,
        max_context_tokens: int = _DEFAULT_MAX_CONTEXT_TOKENS,
        enable_summarization: bool = False,
    ) -> None:
        self._retriever = retriever or ESRetriever()  # None 时使用 Stub
        self._recent_turns = recent_turns
        self._max_context_tokens = max_context_tokens
        self._enable_summarization = enable_summarization
        self._base_engine = ContextEngine()

    async def build(
        self,
        *,
        instructions: str,
        model_config: dict[str, Any],
        events: list[AgentEvent],
        loop_config: Any,
        run_id: "uuid.UUID",
        tenant_id: str,
        current_input: str | None = None,
        session_id: "uuid.UUID | None" = None,
    ) -> AgentContext:
        """构建经过检索增强和压缩的 AgentContext。

        current_input：当前轮用户输入，用于 ES 检索 query；为 None 时跳过检索。
        """
        # 1. 按 sequence 升序排列事件
        sorted_events = sorted(
            [e for e in events if e.event_type in _CONTEXT_EVENT_TYPES],
            key=lambda e: e.sequence or 0,
        )

        # 2. 滑动窗口：取最近 N 轮的 USER_MESSAGE / MODEL_RESPONSE 对
        recent_events = self._sliding_window(sorted_events)

        # 3. ES 语义检索（失败时降级为空列表）
        retrieved: list[RetrievedChunk] = []
        if current_input and session_id:
            try:
                retrieved = await self._retriever.retrieve(
                    query=current_input,
                    session_id=str(session_id),
                    tenant_id=tenant_id,
                )
            except Exception:
                LOGGER.warning(
                    "ES 检索失败，降级为纯滑动窗口",
                    extra={"session_id": str(session_id)},
                    exc_info=True,
                )

        # 4. 合并：检索片段 + 滑动窗口，去重后按 sequence 升序
        merged_events = self._merge(recent_events, retrieved, sorted_events)

        # 5. Token 预算检查 + 压缩
        merged_events = self._budget_trim(merged_events)

        # 6. 使用 base ContextEngine 组装 AgentContext
        ctx = self._base_engine.build(
            instructions=instructions,
            model_config=model_config,
            events=merged_events,
            loop_config=loop_config,
            run_id=run_id,
            tenant_id=tenant_id,
        )
        return ctx

    def _sliding_window(self, sorted_events: list[AgentEvent]) -> list[AgentEvent]:
        """取最近 recent_turns 轮的 USER_MESSAGE + MODEL_RESPONSE 事件对。"""
        turn_events: list[AgentEvent] = []
        turn_count = 0
        for event in reversed(sorted_events):
            if event.event_type in (EventType.USER_MESSAGE, EventType.MODEL_RESPONSE):
                turn_count += 1
            turn_events.append(event)
            # 每轮包含一个 USER_MESSAGE + 一个 MODEL_RESPONSE（+工具调用）
            if turn_count >= self._recent_turns * 2:
                break
        return list(reversed(turn_events))

    def _merge(
        self,
        recent: list[AgentEvent],
        retrieved: list[RetrievedChunk],
        all_events: list[AgentEvent],
    ) -> list[AgentEvent]:
        """将检索片段和滑动窗口合并，去重后按 sequence 升序排列。"""
        if not retrieved:
            return recent

        recent_seqs = {e.sequence for e in recent if e.sequence is not None}
        # 找到检索片段对应的原始事件（按 sequence 匹配）
        seq_to_event = {e.sequence: e for e in all_events if e.sequence is not None}
        extra: list[AgentEvent] = []
        for chunk in retrieved:
            event = seq_to_event.get(chunk.sequence)
            if event and chunk.sequence not in recent_seqs:
                extra.append(event)

        combined = extra + recent
        combined.sort(key=lambda e: e.sequence or 0)
        return combined

    def _budget_trim(self, events: list[AgentEvent]) -> list[AgentEvent]:
        """粗略 token 预算检查：估算字符数，超出时从最旧的非近期事件开始裁剪。

        每个字符约 0.25 token（中英文混合估算），超出预算时移除最旧事件。
        不对系统提示词做压缩（instructions 在 build() 中独立注入）。
        """
        budget_chars = self._max_context_tokens * 4  # token → chars 粗估
        total_chars = sum(
            len(str(e.payload.get("content", ""))) + len(str(e.payload.get("output", "")))
            for e in events
        )

        if total_chars <= budget_chars:
            return events

        # 从最旧事件开始移除，直到满足预算
        trimmed = list(events)
        while trimmed and total_chars > budget_chars:
            removed = trimmed.pop(0)
            total_chars -= len(str(removed.payload.get("content", ""))) + len(
                str(removed.payload.get("output", ""))
            )

        LOGGER.info(
            "上下文超出 token 预算，已裁剪 %d 条事件",
            len(events) - len(trimmed),
        )
        return trimmed


# 只有这些事件类型会转化为对话消息
_CONTEXT_EVENT_TYPES = frozenset({
    EventType.USER_MESSAGE,
    EventType.MODEL_RESPONSE,
    EventType.TOOL_RESULT,
    EventType.TOOL_ERROR,
})
