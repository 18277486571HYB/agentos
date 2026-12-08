"""正式的上下文组装应用服务。

PostgreSQL EventStore 是事实源；最近窗口直接来自事件流，较早历史通过
ContextRetrieverPort 从 Elasticsearch 召回。该模块不依赖任何基础设施 SDK。

上下文超出模型窗口时只允许一种压缩手段：调用大模型生成可累积的语义摘要。
本模块不做有损投影、首尾截断或静默整轮裁剪——摘要不可用时直接抛错，让任务
显式失败，而不是让模型基于残缺的历史生成看起来正常的回答。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from agentos.domain.context_summary import validate_summary
from agentos.domain.errors import ContextCompressionError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole, ModelMessage, ToolCall, UsageMetrics
from agentos.domain.model_history import (
    estimate_tokens,
    message_tokens,
    messages_tokens,
    validate_history,
)
from agentos.runtime.context import AgentContext

if TYPE_CHECKING:
    from agentos.application.ports.context_compressor import ContextCompressorPort
    from agentos.application.ports.context_retriever import ContextRetrieverPort
    from agentos.application.ports.usage import UsageRecorder
    from agentos.domain.ports import AgentEventStoreReader, AgentEventStoreWriter

LOGGER = logging.getLogger(__name__)

# 可压缩历史少于这么多条消息时摘要没有收益，直接交给预算检查。
_MIN_COMPRESSIBLE_MESSAGES = 2


@dataclass(frozen=True, slots=True)
class ContextCompressionResult:
    """一次成功压缩的事实：新摘要事件与其覆盖边界。"""

    event: AgentEvent
    compressed_to_sequence: int


@dataclass(frozen=True, slots=True)
class ContextCompressionDraft:
    """尚未落库的上下文压缩草稿。

    用于把耗时的远端摘要 LLM 调用与数据库写事务拆开：先在事务外生成草稿，
    再开启短事务校验并发覆盖并持久化，避免长事务占用连接池。
    """

    event: AgentEvent
    compressed_to_sequence: int
    original_tokens: int
    projected_tokens: int
    summary_attempts: int


def _event_to_message(event: AgentEvent, *, legacy_user: bool = False) -> ModelMessage | None:
    """把一条持久化事件转换成模型能理解的一条消息。

    事件表记录的是 Agent 执行事实，模型请求需要的是标准消息序列：
    ``USER_MESSAGE`` 变成 user，``MODEL_RESPONSE`` 变成 assistant，工具执行
    结果变成 tool，``CONTEXT_COMPACTED`` 变成包含历史摘要的 system 消息。
    不能识别为模型消息的审计事件（例如 Task 状态事件）会被忽略。

    ``legacy_user=True`` 只用于兼容旧数据：旧 Task 可能没有单独的
    ``USER_MESSAGE`` 事件，需要把 ``TASK_CREATED.payload.input_message`` 补成
    一条 user 消息。新数据不应依赖这个分支。
    """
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
        summary = str(payload.get("summary", "")).strip()
        return ModelMessage(role=MessageRole.SYSTEM, content=summary) if summary else None
    if legacy_user and event.event_type == EventType.TASK_CREATED:
        content = str(payload.get("input_message", ""))
        return ModelMessage(role=MessageRole.USER, content=content) if content else None
    return None


def _compaction_covered_sequence(event: AgentEvent | None) -> int | None:
    """摘要已经覆盖到的最大 sequence；None 表示没有压缩事件。"""
    if event is None:
        return None
    raw = event.payload.get("compressed_to_sequence")
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return event.sequence


def _with_instructions(
    platform_instructions: str,
    instructions: str,
    messages: tuple[ModelMessage, ...] | list[ModelMessage],
) -> tuple[ModelMessage, ...]:
    """按优先级把平台规则和 Session 指令放在历史前面。"""
    prefix: list[ModelMessage] = []
    if platform_instructions.strip():
        prefix.append(ModelMessage(role=MessageRole.SYSTEM, content=platform_instructions.strip()))
    if instructions.strip():
        prefix.append(ModelMessage(role=MessageRole.SYSTEM, content=instructions.strip()))
    return tuple(prefix) + tuple(messages)


class ContextEngine:
    """为每次模型调用从 PG 和 ES 构造有界的 AgentContext。"""

    def __init__(
        self,
        event_reader: AgentEventStoreReader,
        retriever: ContextRetrieverPort,
        compressor: ContextCompressorPort | None = None,
        usage_recorder: UsageRecorder | None = None,
        compressor_model: str | None = None,
        event_writer: AgentEventStoreWriter | None = None,
    ) -> None:
        self._event_reader = event_reader
        self._event_writer = event_writer or event_reader
        # 过渡期保留：ContextEngine 不再自动检索历史，历史由 history.* 工具按需读取。
        # 参数仅为构造兼容保留，检索器实例仍装配给历史工具使用。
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
        reserved_tokens: int = 0,
        platform_instructions: str = "",
    ) -> AgentContext:
        """构造一次模型调用实际使用的运行时上下文。

        ``events`` 不传时，从当前 UoW 绑定的 EventStore 读取会话事件；传入时
        使用调用方已读取的事件快照。方法会把 Session 指令、历史消息、当前输入
        和恢复所需的工具调用状态组装到 ``AgentContext`` 中。

        参数说明：
        - ``instructions``：Session 级 Agent 行为规则，作为第二条 system 消息；
        - ``platform_instructions``：AgentOS 平台基础规则，作为第一条 system 消息；
        - ``model_config``：本次模型配置，保留在接口中供上下文适配器使用；
        - ``loop_config``：上下文窗口、输入预算、最近轮次等运行策略；
        - ``run_id``：本次 AgentRun 的 ID，写入返回的运行时上下文；
        - ``tenant_id`` / ``session_id``：限定事件读取和租户隔离范围；
        - ``query``：用于历史语义检索的查询文本，通常是当前用户输入；
        - ``current_input``：本轮必须发送给模型的用户消息；
        - ``events``：可选的已读取事件快照，避免重复读取数据库；
        - ``task_id``：用于识别本 Task 尚未完成的工具调用；
        - ``reserved_tokens``：本次额外挂载但不在事件流中的文本 token 数，
          例如附件说明；它会计入最终输入预算，但不会被重复追加到历史消息中。
        """
        event_history = list(events) if events is not None else []
        messages = await self.build_context(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
            events=event_history,
            current_input=current_input,
            current_task_id=task_id,
        )
        final_messages = _with_instructions(platform_instructions, instructions, messages)
        self._enforce_budget(
            list(final_messages),
            loop_config,
            extra_tokens=reserved_tokens,
        )
        context = AgentContext.create(
            run_id=run_id,
            tenant_id=tenant_id,
            config=loop_config,
        )
        return replace(
            context,
            messages=final_messages,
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
        current_task_id: uuid.UUID | None = None,
    ) -> list[ModelMessage]:
        """构造发送给模型的消息列表，不包含独立的 ``tools`` 参数。

        上下文只由三部分组成：**摘要 → 最近窗口 → 当前输入**。

        1. **摘要事件**：最新的 ``CONTEXT_COMPACTED``，代表它覆盖的早期历史，
           直接作为一条 system 消息注入。
        2. **最近窗口**：摘要之后最新的若干完整对话轮次，优先保留原文。
        3. **当前输入**：本轮用户消息；事件流已包含时不重复追加。

        历史检索不再由 ContextEngine 自动触发：缺失的历史由模型通过
        ``history.search`` / ``history.get_chain`` 按需获取。检索失败也不会
        回退成「完整较早历史」——那会静默塞满窗口并掩盖失败。

        临时（ephemeral）工具结果（如历史检索片段）只在产生它的当前任务内
        可见；之前任务的结果不进基础上下文，避免检索原文反复污染后续对话。

        ``events`` 是调用方已经读取的事件快照；传入时不会再次读取事件存储。
        调用方不传快照时使用空历史，适用于已经在外层完成事件读取的上下文组装。
        最后会校验工具消息配对和总输入预算。

        参数说明：
        - ``session_id`` / ``tenant_id``：限定历史事件的会话和租户范围；
        - ``query``：当前问题文本（保留参数以兼容调用方，不再触发自动检索）；
        - ``loop_config``：最近窗口与分区预算策略；
        - ``events``：可选的事件快照；
        - ``current_input``：本轮用户输入，若事件流中尚未包含则追加一条 user 消息；
        - ``current_task_id``：当前任务 ID，用于判定 ephemeral 结果是否属于本轮。
        """
        all_events = list(events) if events is not None else []
        all_events.sort(key=lambda event: event.sequence or 0)
        if not all_events:
            return self._fallback_current_input(current_input)

        # 失败任务的工具过程无法配对（任务中止后不会再写 TOOL_RESULT），留在
        # 历史里会让同会话后续任务的整段消息校验失败；与 compress_context 同一
        # 口径剔除，只保留各步结论正文。挂起（未终态）任务不受影响。
        all_events = self._drop_failed_task_steps(all_events)
        all_events = self._drop_ephemeral_tool_results(all_events, current_task_id=current_task_id)

        compaction_event, uncovered_events = self._split_at_last_compaction(all_events)
        legacy_task_ids = self._legacy_task_ids(uncovered_events)
        recent_tail, _ = self._split_recent_tail(
            uncovered_events,
            loop_config.context_recent_window,
            legacy_task_ids,
            max_tokens=self._recent_window_budget(loop_config),
        )
        # 并行工具结果按模型声明的调用顺序重排，恢复时消息顺序与原始响应一致。
        recent_tail = self._order_tool_result_events(recent_tail)

        messages: list[ModelMessage] = []
        if compaction_event is not None:
            summary = _event_to_message(compaction_event)
            if summary is not None:
                messages.append(summary)
        for event in recent_tail:
            message = self._event_message(event, legacy_task_ids)
            if message is not None:
                messages.append(message)

        if current_input and not self._contains_current_user(messages, current_input):
            messages.append(ModelMessage(role=MessageRole.USER, content=current_input))

        self._validate_messages(messages)
        self._enforce_budget(messages, loop_config)
        return messages

    async def prepare_compression(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
        events: list[AgentEvent],
        current_input: str | None = None,
        extra_tokens: int = 0,
    ) -> ContextCompressionDraft | None:
        """在事务外评估历史体积并调用摘要模型生成待落库草稿。

        本方法不执行任何数据库读写，适合在关闭读事务之后执行远端 LLM 调用，
        随后再由调用方开启短写事务通过 ``commit_compression_draft`` 落库。
        """
        _ = query
        all_events = list(events)
        all_events.sort(key=lambda event: event.sequence or 0)
        if not all_events:
            return None

        compaction_event, uncovered_events = self._split_at_last_compaction(all_events)
        uncovered_events = self._drop_failed_task_steps(uncovered_events)
        # 临时检索结果不进摘要：摘要会长期留在上下文里，把检索原文写进摘要
        # 等于让一次性片段永久占据预算。
        uncovered_events = self._drop_ephemeral_tool_results(uncovered_events, current_task_id=None)
        legacy_task_ids = self._legacy_task_ids(uncovered_events)
        # 保留的最近窗口受「摘要目标体积」约束：目标比例的语义是
        # 「压缩后应落在什么量级」，因此尾窗口单独一项就不能超过它，
        # 否则压完仍然超过目标，说明这次摘要没有实际收益。
        # context_recent_tokens 显式配置时取两者较小值。
        recent_cap = loop_config.context_compression_target_tokens
        if loop_config.context_recent_tokens is not None:
            recent_cap = min(recent_cap, loop_config.context_recent_tokens)
        recent_tail, older_history_events = self._split_recent_tail(
            uncovered_events,
            loop_config.context_recent_window,
            legacy_task_ids,
            max_tokens=recent_cap,
        )
        if not older_history_events:
            return None

        original_tokens = (
            self._history_tokens(compaction_event, uncovered_events, legacy_task_ids)
            + estimate_tokens(current_input or "")
            + extra_tokens
        )
        if original_tokens <= loop_config.context_compression_trigger_tokens:
            return None

        compress_messages = self._messages_for(older_history_events, legacy_task_ids)
        if len(compress_messages) < _MIN_COMPRESSIBLE_MESSAGES:
            return None

        if self._compressor is None:
            raise ContextCompressionError(
                f"上下文约 {original_tokens} token，超过触发阈值 "
                f"{loop_config.context_compression_trigger_tokens}，但没有配置摘要模型",
                stage="unavailable",
            )

        summary, attempts = await self._summarize(
            compress_messages,
            previous_summary=self._compaction_summary(compaction_event),
            tenant_id=tenant_id,
            session_id=session_id,
            loop_config=loop_config,
        )

        summary_budget = self._summary_budget(loop_config)
        summary_tokens = estimate_tokens(summary)
        if summary_tokens > summary_budget:
            raise ContextCompressionError(
                f"历史摘要约 {summary_tokens} token，超过摘要预算 {summary_budget}",
                stage="summary_budget",
                attempts=attempts,
            )

        # 摘要后前缀由「上一条摘要 + 这段历史」变成「新摘要」，先确认它确实
        # 把上下文压进了窗口，再落库：否则下一轮还会重复压缩同一段历史。
        projected_tokens = (
            estimate_tokens(summary)
            + self._history_tokens(None, recent_tail, legacy_task_ids)
            + estimate_tokens(current_input or "")
            + extra_tokens
        )
        if projected_tokens > loop_config.context_input_budget_tokens:
            raise ContextCompressionError(
                f"摘要后上下文约 {projected_tokens} token，仍超过输入预算 "
                f"{loop_config.context_input_budget_tokens}",
                stage="budget",
                attempts=attempts,
            )

        draft_event = AgentEvent.create(
            tenant_id=tenant_id,
            session_id=session_id,
            event_type=EventType.CONTEXT_COMPACTED,
            payload={
                "summary": summary,
                "compressed_from_sequence": older_history_events[0].sequence,
                "compressed_to_sequence": older_history_events[-1].sequence,
                "previous_compaction_sequence": (
                    compaction_event.sequence if compaction_event is not None else None
                ),
                "summary_model": self._compressor_model,
                "summary_chars": len(summary),
                "summary_attempts": attempts,
            },
        )
        return ContextCompressionDraft(
            event=draft_event,
            compressed_to_sequence=older_history_events[-1].sequence or 0,
            original_tokens=original_tokens,
            projected_tokens=projected_tokens,
            summary_attempts=attempts,
        )

    async def commit_compression_draft(
        self,
        draft: ContextCompressionDraft,
        *,
        latest_events: list[AgentEvent] | None = None,
    ) -> ContextCompressionResult:
        """在短写事务中持久化压缩草稿，并防并发重复压缩。

        当提供 ``latest_events`` 时，先检查在摘要 LLM 调用期间是否已有其他并发任务
        追加了覆盖范围不小于本次草稿的 ``CONTEXT_COMPACTED`` 事件；若有则直接复用
        已有摘要，避免同一段历史被重复落库。
        """
        if latest_events is not None:
            sorted_latest = sorted(latest_events, key=lambda event: event.sequence or 0)
            existing_compaction, _ = self._split_at_last_compaction(sorted_latest)
            existing_covered = _compaction_covered_sequence(existing_compaction)
            if (
                existing_compaction is not None
                and existing_covered is not None
                and existing_covered >= draft.compressed_to_sequence
            ):
                LOGGER.info(
                    "检测到并发任务已完成更晚或同等范围的上下文压缩，跳过重复写入",
                    extra={
                        "session_id": str(draft.event.session_id),
                        "draft_compressed_to": draft.compressed_to_sequence,
                        "existing_compressed_to": existing_covered,
                    },
                )
                return ContextCompressionResult(
                    event=existing_compaction,
                    compressed_to_sequence=existing_covered,
                )

        append_fn = getattr(self._event_writer, "append", None)
        if not callable(append_fn):
            raise ContextCompressionError(
                "未配置可用的事件写入器，无法持久化上下文摘要事件",
                stage="persist",
            )
        persisted_event: AgentEvent = await append_fn(draft.event)
        LOGGER.info(
            "上下文历史已压缩",
            extra={
                "session_id": str(draft.event.session_id),
                "original_tokens": draft.original_tokens,
                "projected_tokens": draft.projected_tokens,
                "summary_attempts": draft.summary_attempts,
            },
        )
        return ContextCompressionResult(
            event=persisted_event,
            compressed_to_sequence=draft.compressed_to_sequence,
        )

    async def compress_context(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
        query: str,
        loop_config: LoopConfig,
        current_input: str | None = None,
        events: list[AgentEvent] | None = None,
        extra_tokens: int = 0,
    ) -> ContextCompressionResult | None:
        """按完整历史体积判断并追加历史摘要。

        事件快照由调用方传入时，压缩会返回刚持久化的摘要事件；调用方提交
        当前事务后可直接在内存中更新快照，避免再次完整读取 Session。

        参数说明：
        - ``session_id`` / ``tenant_id``：摘要事件所属的会话和租户；
        - ``query``：当前问题，供本轮历史体积和后续检索语义使用；
        - ``loop_config``：摘要触发阈值、最近窗口和摘要模型预算；
        - ``current_input``：本轮用户输入，计入压缩前后的输入预算；
        - ``events``：可选的事件快照，不传时从事件读取端口加载；
        - ``extra_tokens``：instructions、附件说明等本轮额外挂载文本的 token 数。
        """
        all_events = (
            list(events)
            if events is not None
            else await self._event_reader.load_session_events(session_id, tenant_id)
        )
        draft = await self.prepare_compression(
            session_id=session_id,
            tenant_id=tenant_id,
            query=query,
            loop_config=loop_config,
            events=all_events,
            current_input=current_input,
            extra_tokens=extra_tokens,
        )
        if draft is None:
            return None
        return await self.commit_compression_draft(draft)

    async def _summarize(
        self,
        messages: list[ModelMessage],
        *,
        previous_summary: str | None,
        tenant_id: str,
        session_id: uuid.UUID,
        loop_config: LoopConfig,
    ) -> tuple[str, int]:
        """生成累积摘要；输入超过压缩模型窗口时按完整工具组分块滚动摘要。"""
        assert self._compressor is not None  # 调用方已保证
        compressor = self._compressor
        running = previous_summary
        total_attempts = 0
        chunks = _pack_chunks(
            messages,
            limit_tokens=loop_config.context_summary_input_tokens,
            base_tokens=estimate_tokens(running or ""),
        )
        for index, chunk in enumerate(chunks, start=1):
            request: list[ModelMessage] = []
            if running:
                request.append(
                    ModelMessage(
                        role=MessageRole.SYSTEM,
                        content=f"此前历史的累积摘要（请与新内容合并成一份完整摘要）：\n{running}",
                    )
                )
            request.extend(chunk)
            outcome = await compressor.compress(
                request,
                tenant_id=tenant_id,
                max_chars=loop_config.context_summary_max_chars,
                max_tokens=loop_config.context_summary_max_tokens,
                max_attempts=loop_config.context_compression_max_attempts,
            )
            running = outcome.summary
            total_attempts += outcome.attempts
            await self._record_usage(
                outcome.usage,
                tenant_id=tenant_id,
                session_id=session_id,
                correlation_id=f"context-compression:{session_id}:chunk-{index}",
            )

        summary = validate_summary(running or "", max_chars=loop_config.context_summary_max_chars)
        return summary, total_attempts

    @staticmethod
    def _enforce_budget(
        messages: list[ModelMessage],
        loop_config: LoopConfig,
        *,
        extra_tokens: int = 0,
    ) -> None:
        """超过模型输入预算时失败；这里没有任何裁剪分支。"""
        tokens = messages_tokens(messages) + extra_tokens
        if tokens <= loop_config.context_input_budget_tokens:
            return
        raise ContextCompressionError(
            f"上下文约 {tokens} token，超过输入预算 "
            f"{loop_config.context_input_budget_tokens}（窗口 "
            f"{loop_config.context_window_tokens}，输出预留 "
            f"{loop_config.context_output_reserve_tokens}，安全余量 "
            f"{loop_config.context_safety_margin_tokens}）",
            stage="budget",
        )

    @staticmethod
    def _validate_messages(messages: list[ModelMessage]) -> None:
        """拒绝孤立工具结果与丢失配对的工具组。

        历史末尾未落账的工具调用是恢复流程的正常中间态，允许通过；其余
        不完整配对说明事实源里已经缺了数据，必须显式失败而不是静默丢弃。
        """
        validate_history(messages, allow_pending_tail=True)

    def _history_tokens(
        self,
        compaction_event: AgentEvent | None,
        events: list[AgentEvent],
        legacy_task_ids: set[uuid.UUID],
    ) -> int:
        """估算一段历史折算成消息后的 token 体积。"""
        total = 0
        if compaction_event is not None:
            summary = _event_to_message(compaction_event)
            if summary is not None:
                total += message_tokens(summary)
        for event in events:
            message = self._event_message(event, legacy_task_ids)
            if message is not None:
                total += message_tokens(message)
        return total

    def _messages_for(
        self, events: list[AgentEvent], legacy_task_ids: set[uuid.UUID]
    ) -> list[ModelMessage]:
        messages: list[ModelMessage] = []
        for event in events:
            message = self._event_message(event, legacy_task_ids)
            if message is not None:
                messages.append(message)
        return messages

    def _event_message(
        self, event: AgentEvent, legacy_task_ids: set[uuid.UUID]
    ) -> ModelMessage | None:
        return _event_to_message(
            event,
            legacy_user=event.event_type == EventType.TASK_CREATED
            and event.task_id in legacy_task_ids,
        )

    @staticmethod
    def _compaction_summary(compaction_event: AgentEvent | None) -> str | None:
        if compaction_event is None:
            return None
        summary = str(compaction_event.payload.get("summary", "")).strip()
        return summary or None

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
        原文；它们留在上下文里只会挤占窗口，并在摘要时淹没真正有用的历史。
        各步 assistant 正文是模型自己的判断，篇幅很小，去掉 tool_calls 后
        作为普通回复保留。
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
    def _drop_ephemeral_tool_results(
        events: list[AgentEvent],
        *,
        current_task_id: uuid.UUID | None,
    ) -> list[AgentEvent]:
        """剔除不属于当前任务的临时工具结果，并同步摘除其 tool_calls。

        临时结果（如 history.search 的检索片段）由工具输出自己声明
        ``context_policy=ephemeral``，不按工具名硬编码。它们产生当轮可见
        （同一任务内保留），但不应反复进入后续任务的基础上下文或摘要。

        结果被剔除后，对应 ``MODEL_RESPONSE`` 中的工具调用也要摘掉：工具消息
        与调用声明必须成对，否则整段历史消息校验失败。摘除后正文为空的
        assistant 消息没有信息量，一并丢弃。
        """
        dropped_calls: dict[uuid.UUID | None, set[str]] = {}
        kept: list[AgentEvent] = []
        for event in events:
            if (
                event.event_type in {EventType.TOOL_RESULT, EventType.TOOL_ERROR}
                and event.payload.get("context_policy") == "ephemeral"
                and (current_task_id is None or event.task_id != current_task_id)
            ):
                call_id = event.payload.get("tool_call_id") or event.correlation_id
                if isinstance(call_id, str):
                    dropped_calls.setdefault(event.task_id, set()).add(call_id)
                continue
            kept.append(event)
        if not dropped_calls:
            return events

        result: list[AgentEvent] = []
        for event in kept:
            task_dropped = dropped_calls.get(event.task_id)
            raw_calls = event.payload.get("tool_calls")
            if (
                task_dropped
                and event.event_type == EventType.MODEL_RESPONSE
                and isinstance(raw_calls, list)
            ):
                remaining = [
                    call
                    for call in raw_calls
                    if not (
                        isinstance(call, dict)
                        and (call.get("id") or call.get("tool_call_id")) in task_dropped
                    )
                ]
                if len(remaining) != len(raw_calls):
                    if not remaining and not str(event.payload.get("content", "")).strip():
                        continue
                    result.append(
                        replace(event, payload={**event.payload, "tool_calls": remaining})
                    )
                    continue
            result.append(event)
        return result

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
    def _summary_budget(loop_config: LoopConfig) -> int:
        return (
            loop_config.context_summary_budget_tokens
            if loop_config.context_summary_budget_tokens > 0
            else min(10_000, loop_config.context_input_budget_tokens)
        )

    @staticmethod
    def _recent_window_budget(loop_config: LoopConfig) -> int | None:
        return (
            loop_config.context_recent_window_budget_tokens
            if loop_config.context_recent_window_budget_tokens > 0
            else loop_config.context_recent_tokens
        )

    @staticmethod
    def _split_at_last_compaction(
        events: list[AgentEvent],
    ) -> tuple[AgentEvent | None, list[AgentEvent]]:
        """按最新摘要的覆盖范围拆分事件。

        返回值：
        - 第一个值 ``compaction_event``：最近一条 ``CONTEXT_COMPACTED`` 摘要事件；
        - 第二个值 ``uncovered_events``：尚未被该摘要覆盖的原始事件列表。

        ``uncovered_events`` 不是“摘要事件之后的所有事件”，而是按摘要事件
        payload 中的 ``compressed_to_sequence`` 判断后留下的事件。这样可以保留
        摘要生成时特意保留的最近对话原文。
        """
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
        last = events[last_index]
        covered_to = _compaction_covered_sequence(last)
        live = [
            event
            for index, event in enumerate(events)
            if index != last_index
            and event.event_type != EventType.CONTEXT_COMPACTED
            and (covered_to is None or (event.sequence or 0) > covered_to)
        ]
        return last, live

    @staticmethod
    def _split_recent_tail(
        events: list[AgentEvent],
        window: int,
        legacy_task_ids: set[uuid.UUID],
        *,
        max_tokens: int | None = None,
    ) -> tuple[list[AgentEvent], list[AgentEvent]]:
        """把尚未被摘要覆盖的事件分成最近对话和较早历史。

        返回 ``(recent_tail, older_history_events)``：
        - ``recent_tail``：最近若干用户轮次，优先原样保留；
        - ``older_history_events``：同一未摘要范围内更早的事件，预算不足时
          用于语义检索或后续摘要。

        切点落在用户消息上，因此一轮对话中的 assistant 回复、工具调用和工具
        结果不会被拆开。``max_tokens`` 是最近对话的 token 上限，不是全局输入预算。
        """
        if not events:
            return [], []

        def is_user_turn(event: AgentEvent) -> bool:
            return event.event_type == EventType.USER_MESSAGE or (
                event.event_type == EventType.TASK_CREATED and event.task_id in legacy_task_ids
            )

        turn_positions = [index for index, event in enumerate(events) if is_user_turn(event)]
        if not turn_positions:
            return events, []

        cut = turn_positions[-window] if len(turn_positions) >= window else 0

        if max_tokens is not None:
            costs = [_event_tokens(event, legacy_task_ids) for event in events]
            prefix = [0]
            for cost in costs:
                prefix.append(prefix[-1] + cost)
            token_cut = turn_positions[-1]
            for position in reversed(turn_positions[:-1]):
                if prefix[len(events)] - prefix[position] > max_tokens:
                    break
                token_cut = position
            cut = max(cut, token_cut)

        return events[cut:], events[:cut]

    @staticmethod
    def _order_tool_result_events(events: list[AgentEvent]) -> list[AgentEvent]:
        """把一条模型响应和其并行工具结果按声明顺序重新排列。

        工具可以并发执行，因此数据库写入顺序可能是：
        ``tool-B`` 先完成、``tool-A`` 后完成；但 assistant 原始响应中可能先声明
        ``tool-A`` 再声明 ``tool-B``。模型上下文需要保留 assistant 的声明顺序，
        所以这里只调整同一 ``MODEL_RESPONSE`` 后面连续的 TOOL_RESULT/TOOL_ERROR，
        不改变不同模型轮次之间的时间顺序。
        """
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


def _event_tokens(event: AgentEvent, legacy_task_ids: set[uuid.UUID]) -> int:
    """估算一条事件转换成模型消息后会占用的 token 数。

    这里估算的是上下文消息体积，不是数据库事件 JSON 的字节数；事件类型和
    legacy_task_ids 会决定它是否、以及以什么角色进入模型消息序列。
    """
    message = _event_to_message(
        event,
        legacy_user=event.event_type == EventType.TASK_CREATED and event.task_id in legacy_task_ids,
    )
    return message_tokens(message) if message is not None else 0


def _message_units(messages: list[ModelMessage]) -> list[list[ModelMessage]]:
    """把待摘要消息分成不可拆开的上下文单元。

    普通 user/assistant 消息各自是一个单元；assistant 声明工具调用时，后面
    连续的所有 tool 结果会和这条 assistant 消息绑在一起。这样摘要分块时不会
    出现“模型说调用了工具，但摘要输入里没有对应工具结果”的残缺消息组。
    """
    units: list[list[ModelMessage]] = []
    index = 0
    while index < len(messages):
        message = messages[index]
        index += 1
        unit = [message]
        if message.role == MessageRole.ASSISTANT and message.tool_calls:
            while index < len(messages) and messages[index].role == MessageRole.TOOL:
                unit.append(messages[index])
                index += 1
        units.append(unit)
    return units


def _pack_chunks(
    messages: list[ModelMessage],
    *,
    limit_tokens: int,
    base_tokens: int,
) -> list[list[ModelMessage]]:
    """把旧历史按摘要模型的输入上限切成多个连续批次。

    参数说明：
    - ``messages``：准备交给摘要模型的旧历史消息，不是主模型最终请求的全部消息；
    - ``limit_tokens``：每个摘要批次允许使用的输入 token 上限；
    - ``base_tokens``：每个批次都会重复携带的内容 token 数，通常是上一轮
      累积摘要。它必须从每批预算中预留出来。

    返回的每个 chunk 都不会拆开一组 assistant tool_calls 与其 tool 结果。
    ``_summarize()`` 会依次执行：
    ``上一轮摘要 + chunk-1 → 新摘要``，再用 ``新摘要 + chunk-2`` 继续处理。
    如果某个不可拆单元自身超过 ``limit_tokens``，会在分块阶段显式失败，
    不会向摘要模型发送必然超预算的请求。
    """
    chunks: list[list[ModelMessage]] = []
    current: list[ModelMessage] = []
    size = base_tokens
    for unit in _message_units(messages):
        unit_tokens = sum(message_tokens(message) for message in unit)
        if unit_tokens + base_tokens > limit_tokens:
            raise ContextCompressionError(
                f"单个不可拆历史消息组约 {unit_tokens + base_tokens} token，"
                f"超过摘要模型输入预算 {limit_tokens}",
                stage="summarize",
            )
        if current and size + unit_tokens > limit_tokens:
            chunks.append(current)
            current, size = [], base_tokens
        current.extend(unit)
        size += unit_tokens
    if current:
        chunks.append(current)
    return chunks
