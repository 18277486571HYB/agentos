"""正式的上下文组装应用服务。

PostgreSQL EventStore 是事实源；最近窗口直接来自事件流，较早历史通过
ContextRetrieverPort 从 Elasticsearch 召回。该模块不依赖任何基础设施 SDK。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole, ModelMessage, UsageMetrics
from agentos.runtime.context import AgentContext

if TYPE_CHECKING:
    from agentos.application.ports.context_compressor import (
        ContextCompressorPort,
        UsageAwareContextCompressorPort,
    )
    from agentos.application.ports.context_retriever import ContextRetrieverPort
    from agentos.application.ports.usage import UsageRecorder
    from agentos.domain.ports import EventStore

LOGGER = logging.getLogger(__name__)

_CONVERSATIONAL_TYPES = frozenset(
    {
        EventType.USER_MESSAGE,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_RESULT,
        EventType.TOOL_ERROR,
        EventType.CONTEXT_COMPACTED,
    }
)
_INDEXABLE_TYPES = frozenset(
    {
        EventType.USER_MESSAGE,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_RESULT,
        EventType.TOOL_ERROR,
    }
)


def _event_content(event: AgentEvent) -> str:
    """从事件 payload 提取用于上下文和预算计算的文本。"""
    payload = event.payload
    if event.event_type in {EventType.USER_MESSAGE, EventType.MODEL_RESPONSE}:
        return str(payload.get("content", ""))
    if event.event_type == EventType.TOOL_RESULT:
        return str(payload.get("output", ""))
    if event.event_type == EventType.TOOL_ERROR:
        return str(payload.get("error", ""))
    if event.event_type == EventType.TASK_CREATED:
        return str(payload.get("input_message", ""))
    if event.event_type == EventType.CONTEXT_COMPACTED:
        return str(payload.get("summary", ""))
    return ""


def _event_to_message(event: AgentEvent, *, legacy_user: bool = False) -> ModelMessage | None:
    """将单条事件转换为模型消息。"""
    payload = event.payload
    if event.event_type == EventType.USER_MESSAGE:
        return ModelMessage(role=MessageRole.USER, content=str(payload.get("content", "")))
    if event.event_type == EventType.MODEL_RESPONSE:
        return ModelMessage(role=MessageRole.ASSISTANT, content=str(payload.get("content", "")))
    if event.event_type == EventType.TOOL_RESULT:
        tool_call_id = event.correlation_id or payload.get("tool_call_id", "")
        return ModelMessage(
            role=MessageRole.TOOL,
            content=str(payload.get("output", "")),
            tool_call_id=str(tool_call_id) if tool_call_id else None,
        )
    if event.event_type == EventType.TOOL_ERROR:
        tool_call_id = event.correlation_id or payload.get("tool_call_id", "")
        return ModelMessage(
            role=MessageRole.TOOL,
            content=f"[error] {payload.get('error', '')}",
            tool_call_id=str(tool_call_id) if tool_call_id else None,
        )
    if event.event_type == EventType.CONTEXT_COMPACTED:
        summary = str(payload.get("summary", ""))
        return ModelMessage(role=MessageRole.SYSTEM, content=summary) if summary else None
    if legacy_user and event.event_type == EventType.TASK_CREATED:
        content = str(payload.get("input_message", ""))
        return ModelMessage(role=MessageRole.USER, content=content) if content else None
    return None


def _total_chars(messages: list[ModelMessage]) -> int:
    return sum(len(message.content) for message in messages)


class ContextEngine:
    """为每次模型调用从 PG 和 ES 构造有界的 AgentContext。"""

    def __init__(
        self,
        event_store: EventStore,
        retriever: ContextRetrieverPort,
        compressor: ContextCompressorPort | None = None,
        usage_recorder: UsageRecorder | None = None,
        compressor_model: str | None = None,
    ) -> None:
        self._store = event_store
        self._retriever = retriever
        self._compressor = compressor
        self._usage_recorder = usage_recorder
        self._compressor_model = compressor_model

    async def build(
        self,
        *,
        instructions: str,
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        run_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        query: str,
        current_input: str | None = None,
        events: list[AgentEvent] | None = None,
    ) -> AgentContext:
        """构造正式运行时上下文；事件缺省时从当前 UoW 的 PG 读取。"""
        messages = await self.build_context(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
            events=events,
            current_input=current_input,
        )
        context = AgentContext.create(
            run_id=run_id,
            tenant_id=tenant_id,
            config=loop_config,
            system_prompt=instructions,
        )
        return replace(context, messages=tuple(messages))

    async def build_context(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
        events: list[AgentEvent] | None = None,
        current_input: str | None = None,
    ) -> list[ModelMessage]:
        """返回 `[摘要] + [历史召回] + [最近窗口]` 的消息列表。"""
        all_events = (
            list(events)
            if events is not None
            else await self._store.load_session_events(session_id, tenant_id)
        )
        all_events.sort(key=lambda event: event.sequence or 0)
        if not all_events:
            return self._fallback_current_input(current_input)

        compaction_event, post_compaction = self._split_at_last_compaction(all_events)
        legacy_task_ids = self._legacy_task_ids(post_compaction)
        recent_tail, middle_window = self._split_recent_tail(
            post_compaction,
            loop_config.context_recent_window,
            legacy_task_ids,
        )

        retrieved: list[AgentEvent] = []
        if middle_window and query:
            max_sequence = max((event.sequence or 0) for event in middle_window)
            try:
                retrieved = await self._retriever.retrieve(
                    query=query,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    max_sequence=max_sequence,
                    top_k=loop_config.context_retrieval_top_k,
                )
            except Exception as exc:
                LOGGER.warning("历史上下文检索失败，降级为中间窗口尾部：%s", exc)
                retrieved = middle_window[-loop_config.context_retrieval_top_k :]

        merged = self._merge_events(retrieved, recent_tail)
        messages: list[ModelMessage] = []
        if compaction_event is not None:
            summary = _event_to_message(compaction_event)
            if summary is not None:
                messages.append(summary)
        for event in merged:
            message = _event_to_message(
                event,
                legacy_user=event.event_type == EventType.TASK_CREATED
                and event.task_id in legacy_task_ids,
            )
            if message is not None:
                messages.append(message)

        if current_input and not self._contains_current_user(messages, current_input):
            messages.append(ModelMessage(role=MessageRole.USER, content=current_input))
        return self._budget_trim(messages, loop_config)

    async def maybe_compress(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
    ) -> bool:
        """超出预算时压缩中间历史，并将摘要作为新事件写回 PG。"""
        if self._compressor is None:
            return False
        messages = await self.build_context(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
        )
        threshold_chars = int(loop_config.max_context_chars * loop_config.compression_threshold)
        if not messages or _total_chars(messages) <= threshold_chars:
            return False

        all_events = await self._store.load_session_events(session_id, tenant_id)
        _, post_compaction = self._split_at_last_compaction(all_events)
        legacy_task_ids = self._legacy_task_ids(post_compaction)
        _, to_compress = self._split_recent_tail(
            post_compaction, loop_config.context_recent_window, legacy_task_ids
        )
        compress_messages = [
            message
            for event in to_compress
            if (
                message := _event_to_message(
                    event,
                    legacy_user=event.event_type == EventType.TASK_CREATED
                    and event.task_id in legacy_task_ids,
                )
            )
            is not None
        ]
        if not compress_messages:
            return False

        try:
            if isinstance(self._compressor, UsageAwareContextCompressorPort):
                summary, usage = await self._compressor.compress_with_usage(
                    compress_messages,
                    tenant_id=tenant_id,
                )
                await self._record_usage(
                    usage,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    correlation_id=f"context-compression:{session_id}:{to_compress[0].sequence}:{to_compress[-1].sequence}",
                )
            else:
                summary = await self._compressor.compress(
                    compress_messages,
                    tenant_id=tenant_id,
                )
        except Exception as exc:
            LOGGER.warning("上下文压缩失败，继续使用未压缩上下文：%s", exc)
            return False
        if not summary.strip():
            return False

        compaction_event = AgentEvent.create(
            tenant_id=tenant_id,
            session_id=session_id,
            event_type=EventType.CONTEXT_COMPACTED,
            payload={
                "summary": summary,
                "compressed_from_sequence": to_compress[0].sequence,
                "compressed_to_sequence": to_compress[-1].sequence,
            },
        )
        await self._store.append(compaction_event)
        LOGGER.info("上下文历史已压缩", extra={"session_id": str(session_id)})
        return True

    async def _record_usage(
        self,
        usage: UsageMetrics | None,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        correlation_id: str,
    ) -> None:
        if usage is None or self._usage_recorder is None:
            return
        try:
            await self._usage_recorder.record_metrics(
                usage=usage,
                tenant_id=tenant_id,
                agent_id="context-compressor",
                session_id=session_id,
                model_id=self._compressor_model,
                correlation_id=correlation_id,
            )
        except Exception:
            LOGGER.warning("上下文压缩用量落账失败", exc_info=True)

    @staticmethod
    def _fallback_current_input(current_input: str | None) -> list[ModelMessage]:
        if not current_input:
            return []
        return [ModelMessage(role=MessageRole.USER, content=current_input)]

    @staticmethod
    def _contains_current_user(messages: list[ModelMessage], content: str) -> bool:
        return any(
            message.role == MessageRole.USER and message.content == content for message in messages
        )

    @staticmethod
    def _legacy_task_ids(events: list[AgentEvent]) -> set[uuid.UUID]:
        user_task_ids = {
            event.task_id
            for event in events
            if event.event_type == EventType.USER_MESSAGE and event.task_id is not None
        }
        return {
            event.task_id
            for event in events
            if event.event_type == EventType.TASK_CREATED
            and event.task_id is not None
            and event.task_id not in user_task_ids
            and str(event.payload.get("input_message", ""))
        }

    @staticmethod
    def _split_at_last_compaction(
        events: list[AgentEvent],
    ) -> tuple[AgentEvent | None, list[AgentEvent]]:
        last_index = max(
            (
                index
                for index, event in enumerate(events)
                if event.event_type == EventType.CONTEXT_COMPACTED
            ),
            default=-1,
        )
        if last_index < 0:
            return None, events
        return events[last_index], events[last_index + 1 :]

    @staticmethod
    def _split_recent_tail(
        events: list[AgentEvent],
        window: int,
        legacy_task_ids: set[uuid.UUID],
    ) -> tuple[list[AgentEvent], list[AgentEvent]]:
        if not events:
            return [], []
        turns = 0
        cut = len(events)
        for index in range(len(events) - 1, -1, -1):
            event = events[index]
            is_user_turn = event.event_type == EventType.USER_MESSAGE or (
                event.event_type == EventType.TASK_CREATED and event.task_id in legacy_task_ids
            )
            if is_user_turn:
                turns += 1
                if turns >= window:
                    cut = index
                    break
        if turns < window:
            cut = 0
        return events[cut:], events[:cut]

    @staticmethod
    def _merge_events(
        retrieved: list[AgentEvent],
        tail: list[AgentEvent],
    ) -> list[AgentEvent]:
        by_sequence: dict[int, AgentEvent] = {}
        for event in retrieved + tail:
            if event.sequence is not None:
                by_sequence[event.sequence] = event
        return [by_sequence[sequence] for sequence in sorted(by_sequence)]

    @staticmethod
    def _budget_trim(messages: list[ModelMessage], loop_config: LoopConfig) -> list[ModelMessage]:
        budget = loop_config.max_context_chars
        if _total_chars(messages) <= budget:
            return messages
        system = [message for message in messages if message.role == MessageRole.SYSTEM]
        non_system = [message for message in messages if message.role != MessageRole.SYSTEM]
        total = _total_chars(system) + _total_chars(non_system)
        while non_system and total > budget:
            removed = non_system.pop(0)
            total -= len(removed.content)
        return system + non_system
