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
from agentos.domain.loop import LoopConfig, MessageRole, ModelMessage, ToolCall, UsageMetrics
from agentos.domain.model_history import message_groups, message_size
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
        raw_tool_calls = payload.get("tool_calls", [])
        tool_calls: list[ToolCall] = []
        if isinstance(raw_tool_calls, list):
            for raw_call in raw_tool_calls:
                if isinstance(raw_call, dict):
                    call = ToolCall.from_payload(raw_call)
                    if call is not None:
                        tool_calls.append(call)
        metadata: dict[str, Any] = {}
        raw_metadata = payload.get("metadata")
        if isinstance(raw_metadata, dict):
            metadata.update(raw_metadata)
        for key in ("finish_reason", "native_finish_reason", "model", "response_id"):
            if key in payload and payload[key] is not None:
                metadata[key] = payload[key]
        reasoning_content = payload.get("reasoning_content")
        return ModelMessage(
            role=MessageRole.ASSISTANT,
            content=str(payload.get("content", "")),
            tool_calls=tuple(tool_calls),
            reasoning_content=(reasoning_content if isinstance(reasoning_content, str) else None),
            metadata=metadata,
        )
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
        task_id: uuid.UUID | None = None,
    ) -> AgentContext:
        """构造正式运行时上下文；事件缺省时从当前 UoW 的 PG 读取。"""
        event_history = (
            list(events)
            if events is not None
            else await self._store.load_session_events(session_id, tenant_id)
        )
        messages = await self.build_context(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
            events=event_history,
            current_input=current_input,
        )
        context = AgentContext.create(
            run_id=run_id,
            tenant_id=tenant_id,
            config=loop_config,
            system_prompt=instructions,
        )
        return replace(
            context,
            messages=tuple(messages),
            completed_tool_call_ids=frozenset(self._completed_tool_call_ids(event_history)),
            pending_tool_calls=self._pending_tool_calls(event_history, task_id=task_id),
        )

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
        # 失败任务的中间步骤先剔除，再切窗口：失败任务常留下成批的检索/工具
        # 结果，它们对后续对话没有推进作用，却足以把预算吃满，进而把用户
        # 最初的那句提问挤出窗口。
        post_compaction = self._drop_failed_task_steps(post_compaction)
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
    def _completed_tool_call_ids(events: list[AgentEvent]) -> set[str]:
        """收集已持久化的工具终态，供恢复时跳过重复副作用。"""
        completed: set[str] = set()
        for event in events:
            if event.event_type not in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}:
                continue
            tool_call_id = event.correlation_id or event.payload.get("tool_call_id")
            if isinstance(tool_call_id, str) and tool_call_id:
                completed.add(tool_call_id)
        return completed

    @staticmethod
    def _pending_tool_calls(
        events: list[AgentEvent],
        *,
        task_id: uuid.UUID | None = None,
    ) -> tuple[ToolCall, ...]:
        """找到最后一条 assistant 响应中尚未有结果的工具调用。"""
        ordered_events = sorted(
            enumerate(events),
            key=lambda item: (
                item[1].sequence is None,
                item[1].sequence if item[1].sequence is not None else item[0],
            ),
        )
        last_model_position: int | None = None
        last_model_event: AgentEvent | None = None
        for position, (_original_index, event) in enumerate(ordered_events):
            if event.event_type == EventType.MODEL_RESPONSE and (
                task_id is None or event.task_id == task_id
            ):
                last_model_position = position
                last_model_event = event
        if last_model_position is None or last_model_event is None:
            return ()

        raw_calls = last_model_event.payload.get("tool_calls", [])
        if not isinstance(raw_calls, list):
            return ()
        calls: list[ToolCall] = []
        for raw_call in raw_calls:
            if not isinstance(raw_call, dict):
                continue
            call = ToolCall.from_payload(raw_call)
            if call is not None:
                calls.append(call)
        if not calls:
            return ()

        call_ids = {call.id for call in calls}
        completed: set[str] = set()
        for _position, (_original_index, result) in enumerate(
            ordered_events[last_model_position + 1 :],
            start=last_model_position + 1,
        ):
            if result.event_type not in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}:
                continue
            if task_id is not None and result.task_id != task_id:
                continue
            tool_call_id = result.correlation_id or result.payload.get("tool_call_id")
            if isinstance(tool_call_id, str) and tool_call_id in call_ids:
                completed.add(tool_call_id)
        return tuple(call for call in calls if call.id not in completed)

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
    def _drop_failed_task_steps(events: list[AgentEvent]) -> list[AgentEvent]:
        """剔除已失败任务的中间工具过程，保留它各步的结论正文。

        失败任务的工具结果既不能推进对话（任务已经中止），又往往是大段检索
        原文；把它们留在上下文里会挤占预算，导致更早的用户提问被裁掉，模型
        随后只能看到一串 assistant/tool 和一句「继续」。各步 assistant 正文
        是模型自己的判断，篇幅很小，去掉 tool_calls 后作为普通回复保留。
        """
        failed_task_ids = {
            event.task_id
            for event in events
            if event.event_type == EventType.TASK_FAILED and event.task_id is not None
        }
        if not failed_task_ids:
            return events
        kept: list[AgentEvent] = []
        for event in events:
            if event.task_id not in failed_task_ids:
                kept.append(event)
                continue
            if event.event_type in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}:
                continue
            if event.event_type == EventType.MODEL_RESPONSE:
                content = str(event.payload.get("content", "")).strip()
                if not content:
                    # 失败任务里纯工具调用或空响应都没有正文可留，留着只会
                    # 在上下文里形成无信息的连续 assistant 消息。
                    continue
                if event.payload.get("tool_calls"):
                    # 工具调用与结果成对才能进消息列表；结果既然不保留，调用也一并
                    # 摘掉，使这条正文退化为不需要配对的历史回复。
                    kept.append(replace(event, payload={**event.payload, "tool_calls": []}))
                    continue
            kept.append(event)
        return kept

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
        merged = [by_sequence[sequence] for sequence in sorted(by_sequence)]
        return ContextEngine._order_tool_result_events(merged)

    @staticmethod
    def _order_tool_result_events(events: list[AgentEvent]) -> list[AgentEvent]:
        """按 assistant 声明的顺序重排同一响应后的并行工具结果。"""
        ordered: list[AgentEvent] = []
        index = 0
        while index < len(events):
            event = events[index]
            if event.event_type != EventType.MODEL_RESPONSE:
                ordered.append(event)
                index += 1
                continue
            ordered.append(event)
            raw_calls = event.payload.get("tool_calls", [])
            call_order: dict[str, int] = {}
            if isinstance(raw_calls, list):
                for position, raw_call in enumerate(raw_calls):
                    if isinstance(raw_call, dict):
                        call_id = raw_call.get("id") or raw_call.get("tool_call_id")
                        if isinstance(call_id, str):
                            call_order[call_id] = position
            index += 1
            result_events: list[AgentEvent] = []
            while index < len(events) and events[index].event_type in {
                EventType.TOOL_RESULT,
                EventType.TOOL_ERROR,
            }:
                result_events.append(events[index])
                index += 1
            result_events.sort(
                key=lambda item: (
                    call_order.get(
                        item.correlation_id or str(item.payload.get("tool_call_id", "")),
                        len(call_order),
                    ),
                    item.sequence or 0,
                )
            )
            ordered.extend(result_events)
        return ordered

    @staticmethod
    def _budget_trim(messages: list[ModelMessage], loop_config: LoopConfig) -> list[ModelMessage]:
        budget = loop_config.max_context_chars
        groups = message_groups(messages)
        system_groups = [group for group in groups if group[0].role == MessageRole.SYSTEM]
        non_system_groups = [group for group in groups if group[0].role != MessageRole.SYSTEM]
        if not non_system_groups:
            return [message for group in system_groups for message in group]

        def group_size(group: list[ModelMessage]) -> int:
            return sum(message_size(message) for message in group)

        def assemble(kept: list[list[ModelMessage]]) -> list[ModelMessage]:
            return [message for group in system_groups + kept for message in group]

        # 用户消息是唯一可靠的裁剪锚点：从它处切开，剩下的上下文仍能自洽地
        # 回答「我在回应什么」。无差别从头部丢弃消息组会让上下文退化成以
        # assistant/tool 开头，用户随后追问「继续」时模型无从判断所指。
        user_positions = [
            index
            for index, group in enumerate(non_system_groups)
            if group[0].role == MessageRole.USER
        ]
        current_anchor = user_positions[-1] if user_positions else 0
        # 上一轮提问也尽量留住：单字追问（「继续」「好的」）本身不带信息，
        # 全靠它前一格的提问才有意义。
        previous_anchor = (
            user_positions[-2] if len(user_positions) >= 2 else current_anchor
        )
        if sum(group_size(group) for group in non_system_groups[previous_anchor:]) <= budget:
            return assemble(non_system_groups[previous_anchor:])

        # 最近两轮就超预算：退回只保当前轮，再在轮内从旧到新丢弃工具组，
        # 但用户消息和它之后的最后一条回复必须留下。
        kept = non_system_groups[current_anchor:]
        while len(kept) > 1 and sum(group_size(group) for group in kept) > budget:
            removable = next(
                (
                    index
                    for index in range(1, len(kept))
                    if kept[index][0].role != MessageRole.USER
                ),
                None,
            )
            if removable is None:
                break
            kept = kept[:removable] + kept[removable + 1:]
        return assemble(kept)
