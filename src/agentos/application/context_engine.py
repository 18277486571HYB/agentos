"""正式的上下文组装应用服务。

PostgreSQL EventStore 是事实源；最近窗口直接来自事件流，较早历史通过
ContextRetrieverPort 从 Elasticsearch 召回。该模块不依赖任何基础设施 SDK。
"""

from __future__ import annotations

import json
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

# 单个工具组的投影阈值：组内消息字符之和超过它才压缩。取预算的四分之一
# （不低于下限）——一个组独占四分之一以上预算时，剩下的历史已放不下多少
# 有效对话，压缩它比整组丢弃更划算。
_MIN_SHRINK_GROUP_CHARS = 4000
# 压缩后工具结果保留的开头字符数：足以看出成败、错误码与结果形状。
_SHRINK_RESULT_HEAD_CHARS = 400
# 压缩后工具结果保留的结尾字符数：结构化结果的 status、artifact_id 与
# 文档的摘要行常压在末尾，只留开头会让模型看不到这些关键字段。
_SHRINK_RESULT_TAIL_CHARS = 120
# 压缩后工具参数中长字符串保留的字符数：短值（各类 ID、文件名）原样保留，
# 模型才能继续引用它们。
_SHRINK_ARG_VALUE_CHARS = 120
# 嵌套参数整体转为占位说明的字符阈值，避免把大数组塞回上下文。
_SHRINK_NESTED_CHARS = 600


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


def _with_instructions(
    instructions: str, messages: list[ModelMessage]
) -> tuple[ModelMessage, ...]:
    """把 Session 指令作为首条 system 消息放在上下文最前面。

    上下文是从事件流派生出来的，而指令只存在于 Session 配置里；不在这里
    拼进去，模型收到的就只有对话历史，角色设定与行为约束全部失效。
    """
    if not instructions.strip():
        return tuple(messages)
    return (ModelMessage(role=MessageRole.SYSTEM, content=instructions), *messages)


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
        )
        return replace(
            context,
            messages=_with_instructions(instructions, messages),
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
        # 先投影再裁窗：超大的已完成工具组压缩成摘要后，整组通常就能留在
        # 预算内，不必再按用户轮次成组丢弃——丢的是「这轮发生过什么」。
        projected = self._shrink_oversized_groups(messages, loop_config)
        return self._budget_trim(projected, loop_config)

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
    def _shrink_oversized_groups(
        messages: list[ModelMessage], loop_config: LoopConfig
    ) -> list[ModelMessage]:
        """把超大的已完成工具组投影成等价的紧凑摘要。

        事实源是事件库，这里只改变发给模型的派生视图：一次整篇文档写入或
        一次全文附件读取就能占掉数万字符，随后每一轮都要重复发送，直到它被
        预算裁剪整组丢掉——丢掉的还包括「当时做过什么」。摘要在保留工具名、
        tool_call_id 与参数键的前提下压缩体积，协议配对不变，模型仍能看懂
        这一步调用了什么、返回了什么、原内容有多长。

        按组处理而不是按单条消息：只裁 assistant 参数或只裁 tool 结果都会
        让同一步骤前后不一致，也会把调用与结果的信息量压到同一侧。
        """
        budget = loop_config.max_context_chars
        limit = max(_MIN_SHRINK_GROUP_CHARS, budget // 4)
        groups = message_groups(messages)
        projected = _project_groups(groups, threshold=limit, protect_from=len(groups))
        if sum(message_size(message) for message in projected) <= budget:
            return projected

        # 压过一轮仍超预算：历史里还有一批「接近但不到阈值」的工具组在累积
        # 占用（例如连续读了十份中等文档）。此时继续按整组丢弃只能保住当前
        # 轮，而它们的文件名、附件 ID 与结论正是后续追问要用的线索——把当前
        # 轮之前的所有工具组统一压缩，整段历史就能留在预算内。当前轮不压：
        # 模型正在使用它的完整结果，截断等于偷走它刚拿到的输入。
        return _project_groups(groups, threshold=0, protect_from=_last_turn_index(groups))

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

        current_total = sum(group_size(group) for group in non_system_groups[current_anchor:])
        if current_total <= budget:
            # 预算有余额：从当前轮向前按「整轮」扩展，能装多少历史就装多少。
            # 超大工具组投影后通常只剩几百字符，预算往往远未用满；此时若
            # 仍按「倒数第二个用户消息」硬切，模型会丢掉「刚才处理过哪几份
            # 文档」，被追问时只能重新调用工具。按用户轮次（而不是按消息组）
            # 扩展，起点才始终落在用户消息上——否则上下文会退化成以
            # assistant 开头，用户追问「继续」时模型无从判断所指。
            start = current_anchor
            total = current_total
            for position in reversed([p for p in user_positions if p < current_anchor]):
                turn_size = sum(group_size(group) for group in non_system_groups[position:start])
                if total + turn_size > budget:
                    break
                total += turn_size
                start = position
            return assemble(non_system_groups[start:])

        # 连当前轮都超预算：只保当前轮，再在轮内从旧到新丢弃工具组，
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


def _project_groups(
    groups: list[list[ModelMessage]], *, threshold: int, protect_from: int
) -> list[ModelMessage]:
    """按阈值压缩工具组；索引 >= protect_from 的组（当前轮）原样保留。

    普通对话消息不动：用户原话与模型正文本身就是最值得保留的信息。
    """
    projected: list[ModelMessage] = []
    for index, group in enumerate(groups):
        if (
            group[0].tool_calls
            and index < protect_from
            and sum(message_size(message) for message in group) > threshold
        ):
            projected.extend(_shrink_tool_group(group))
            continue
        projected.extend(group)
    return projected


def _last_turn_index(groups: list[list[ModelMessage]]) -> int:
    """最后一个用户消息所在组的下标；它是「当前轮」的起点。"""
    for index in range(len(groups) - 1, -1, -1):
        if groups[index][0].role == MessageRole.USER:
            return index
    return 0


def _shrink_tool_group(group: list[ModelMessage]) -> list[ModelMessage]:
    """压缩一个超限工具组：参数长值摘要化、结果只留开头、丢弃历史推理。"""
    head = group[0]
    projected_head = replace(
        head,
        tool_calls=tuple(_shrink_tool_call(call) for call in head.tool_calls),
        # reasoning 是当前轮推理的产物，历史组里重复发送只有体积没有信息。
        reasoning_content=None,
    )
    projected_results = [
        replace(
            message,
            content=_clip_with_note(
                message.content, _SHRINK_RESULT_HEAD_CHARS, _SHRINK_RESULT_TAIL_CHARS
            ),
        )
        for message in group[1:]
    ]
    return [projected_head, *projected_results]


def _shrink_tool_call(call: ToolCall) -> ToolCall:
    """参数逐键压缩；丢掉原始 JSON 文本，让发送时按压缩后的 args 重新序列化。"""
    return replace(
        call,
        args={key: _shrink_arg_value(value) for key, value in call.args.items()},
        arguments_json=None,
    )


def _shrink_arg_value(value: Any) -> Any:
    """长字符串只留开头并标注原长；嵌套结构过大时整体换成占位说明。

    短值必须原样保留：attachment_id、session_id、display_name 这类标识
    参数是模型后续追问的唯一线索，摘要掉它们等于让模型失忆。
    """
    if isinstance(value, str):
        return _head_with_note(value, _SHRINK_ARG_VALUE_CHARS)
    if isinstance(value, (dict, list)):
        size = len(json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        if size > _SHRINK_NESTED_CHARS:
            return f"<{type(value).__name__} 参数，{size} 字符，已省略>"
    return value


def _head_with_note(text: str, limit: int) -> str:
    """保留开头并标注原长，避免模型以为内容到此为止。"""
    if len(text) <= limit:
        return text
    return f"{text[:limit]}…（已省略，原长 {len(text)} 字符）"


def _clip_with_note(text: str, head: int, tail: int) -> str:
    """保留首尾并标注省略量：关键字段通常集中在开头和结尾，中间是重复正文。"""
    if len(text) <= head + tail:
        return text
    omitted = len(text) - head - tail
    return (
        f"{text[:head]}…（中间省略 {omitted} 字符，原长 {len(text)} 字符）…{text[-tail:]}"
    )
