"""ContextEngine: 为每次模型调用组装 session 上下文消息列表。

规则：只依赖 domain 层类型和 application/ports 中的抽象接口，禁止引入任何基础设施依赖。

核心流程：
  1. 从 PG EventStore 加载 session 全量事件。
  2. 找到最后一个 CONTEXT_COMPACTED 检查点，其之前的事件已被摘要覆盖。
  3. 将检查点之后的事件分为：最近尾窗（recent tail）和中间检索窗（middle window）。
  4. 用 ES 混合检索（向量 + BM25 + 重排）从中间窗召回与 query 最相关的事件。
  5. 拼装最终消息列表：[压缩摘要 SYSTEM] + [检索召回事件] + [最近尾窗事件]。
  6. 若拼装后总字符数超过压缩阈值，触发 LLM 压缩，写入 CONTEXT_COMPACTED 事件。
"""

from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING, Any

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import ModelMessage, MessageRole, LoopConfig

if TYPE_CHECKING:
    from agentos.application.ports.context_compressor import ContextCompressorPort
    from agentos.application.ports.context_retriever import ContextRetrieverPort
    from agentos.domain.ports import EventStore

LOGGER = logging.getLogger(__name__)

# 这些事件类型会被转换为 ModelMessage，其余均跳过
_CONVERSATIONAL_TYPES = frozenset([
    EventType.USER_MESSAGE,
    EventType.MODEL_RESPONSE,
    EventType.TOOL_RESULT,
    EventType.TOOL_ERROR,
    EventType.CONTEXT_COMPACTED,
])


def _event_to_message(event: AgentEvent) -> ModelMessage | None:
    """将单条 AgentEvent 转换为 ModelMessage；不可转换时返回 None。"""
    p = event.payload
    etype = event.event_type

    if etype == EventType.USER_MESSAGE:
        return ModelMessage(role=MessageRole.USER, content=str(p.get("content", "")))

    if etype == EventType.MODEL_RESPONSE:
        return ModelMessage(role=MessageRole.ASSISTANT, content=str(p.get("content", "")))

    if etype == EventType.TOOL_RESULT:
        output = str(p.get("output", ""))
        tool_call_id = event.correlation_id or p.get("tool_call_id", "")
        return ModelMessage(
            role=MessageRole.TOOL,
            content=output,
            tool_call_id=str(tool_call_id) if tool_call_id else None,
        )

    if etype == EventType.TOOL_ERROR:
        error = str(p.get("error", ""))
        tool_call_id = event.correlation_id or p.get("tool_call_id", "")
        return ModelMessage(
            role=MessageRole.TOOL,
            content=f"[error] {error}",
            tool_call_id=str(tool_call_id) if tool_call_id else None,
        )

    if etype == EventType.CONTEXT_COMPACTED:
        summary = str(p.get("summary", ""))
        if not summary:
            return None
        return ModelMessage(role=MessageRole.SYSTEM, content=summary)

    return None


def _total_chars(messages: list[ModelMessage]) -> int:
    return sum(len(m.content) for m in messages)


class ContextEngine:
    """每次 AgentLoop 调用模型前，调用 build_context() 获取消息列表。

    依赖注入：
    - event_store: EventStore (domain port)，从 PG 加载/写入事件。
    - retriever: ContextRetrieverPort，ES 混合检索中间窗事件。
    - compressor: ContextCompressorPort，LLM 压缩旧对话历史；可为 None（降级跳过压缩）。
    """

    def __init__(
        self,
        event_store: EventStore,
        retriever: ContextRetrieverPort,
        compressor: ContextCompressorPort | None = None,
    ) -> None:
        self._store = event_store
        self._retriever = retriever
        self._compressor = compressor

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def build_context(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
    ) -> list[ModelMessage]:
        """返回供本次模型调用使用的消息列表。

        列表结构（按时间顺序）：
          [CONTEXT_COMPACTED 摘要（若有）] + [ES 召回的中间窗事件] + [最近尾窗事件]

        不修改任何持久化状态，只读。
        压缩触发请单独调用 maybe_compress()。
        """
        all_events = await self._store.load_session_events(session_id, tenant_id)
        if not all_events:
            return []

        # 1. 找到最后一个压缩检查点
        compaction_event, post_compaction = self._split_at_last_compaction(all_events)

        # 2. 切分尾窗和中间窗
        recent_tail, middle_window = self._split_recent_tail(
            post_compaction, loop_config.context_recent_window
        )

        # 3. 从中间窗做 ES 检索（若中间窗非空）
        retrieved: list[AgentEvent] = []
        if middle_window and query:
            max_seq = middle_window[-1].sequence or 0
            try:
                retrieved = await self._retriever.retrieve(
                    query=query,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    max_sequence=max_seq,
                    top_k=loop_config.context_retrieval_top_k,
                )
            except Exception as exc:
                # 检索失败降级：直接截取中间窗末尾 top_k 条
                LOGGER.warning("context retrieval failed, falling back to recency: %s", exc)
                retrieved = middle_window[-loop_config.context_retrieval_top_k:]

        # 4. 合并并去重（以 sequence 为主键），保持升序
        merged = self._merge_events(retrieved, recent_tail)

        # 5. 转换为消息列表；若有压缩摘要，最前面插入 SYSTEM 消息
        messages: list[ModelMessage] = []
        if compaction_event is not None:
            msg = _event_to_message(compaction_event)
            if msg is not None:
                messages.append(msg)

        for event in merged:
            msg = _event_to_message(event)
            if msg is not None:
                messages.append(msg)

        return messages

    async def maybe_compress(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
    ) -> bool:
        """若当前 context 超过压缩阈值，触发 LLM 压缩并写入 CONTEXT_COMPACTED 事件。

        返回 True 表示压缩已执行；False 表示未达到阈值或压缩器不可用。
        压缩失败时记录 warning 并返回 False，不向上抛出异常，保证 AgentLoop 可继续运行。
        """
        if self._compressor is None:
            return False

        messages = await self.build_context(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
        )
        if not messages:
            return False

        threshold_chars = int(loop_config.max_context_chars * loop_config.compression_threshold)
        if _total_chars(messages) <= threshold_chars:
            return False

        # 只压缩尾窗之外的部分，尾窗保持原样
        all_events = await self._store.load_session_events(session_id, tenant_id)
        _, post_compaction = self._split_at_last_compaction(all_events)
        recent_tail, to_compress_events = self._split_recent_tail(
            post_compaction, loop_config.context_recent_window
        )

        if not to_compress_events:
            return False

        to_compress_msgs = [
            m for e in to_compress_events
            if (m := _event_to_message(e)) is not None
        ]
        if not to_compress_msgs:
            return False

        try:
            summary = await self._compressor.compress(to_compress_msgs, tenant_id=tenant_id)
        except Exception as exc:
            LOGGER.warning("context compression failed, skipping: %s", exc)
            return False

        # 写入 CONTEXT_COMPACTED 事件；sequence 由 EventStore 赋值
        compaction_event = AgentEvent.create(
            tenant_id=tenant_id,
            session_id=session_id,
            event_type=EventType.CONTEXT_COMPACTED,
            payload={
                "summary": summary,
                # 记录压缩覆盖的 sequence 范围，供 audit 使用
                "compressed_from_sequence": to_compress_events[0].sequence,
                "compressed_to_sequence": to_compress_events[-1].sequence,
            },
        )
        await self._store.append(compaction_event)
        LOGGER.info(
            "context compacted",
            extra={
                "session_id": str(session_id),
                "compressed_events": len(to_compress_events),
            },
        )
        return True

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _split_at_last_compaction(
        events: list[AgentEvent],
    ) -> tuple[AgentEvent | None, list[AgentEvent]]:
        """找到最后一个 CONTEXT_COMPACTED 事件，返回 (该事件, 其后的所有事件)。

        未找到时返回 (None, events)，即全部事件都进入后续处理。
        """
        last_idx = -1
        for i, e in enumerate(events):
            if e.event_type == EventType.CONTEXT_COMPACTED:
                last_idx = i

        if last_idx == -1:
            return None, events

        return events[last_idx], events[last_idx + 1:]

    @staticmethod
    def _split_recent_tail(
        events: list[AgentEvent],
        window: int,
    ) -> tuple[list[AgentEvent], list[AgentEvent]]:
        """将事件列表切为 (recent_tail, middle_window)。

        recent_tail 是末尾 window 条事件（始终注入上下文）；
        middle_window 是更早的部分（通过 ES 检索过滤）。
        """
        if len(events) <= window:
            return events, []
        cut = len(events) - window
        return events[cut:], events[:cut]

    @staticmethod
    def _merge_events(
        retrieved: list[AgentEvent],
        tail: list[AgentEvent],
    ) -> list[AgentEvent]:
        """合并检索结果与尾窗，按 sequence 去重后升序排列。"""
        seen: set[int | None] = set()
        merged: list[AgentEvent] = []
        for e in retrieved + tail:
            key = e.sequence
            if key not in seen:
                seen.add(key)
                merged.append(e)
        merged.sort(key=lambda e: e.sequence or 0)
        return merged
