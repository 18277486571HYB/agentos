from __future__ import annotations

import uuid
from typing import Any

import pytest

from agentos.application.context_engine import ContextCompressionResult, ContextEngine
from agentos.application.ports.context_compressor import CompressionOutcome
from agentos.domain.errors import ContextCompressionError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole
from agentos.domain.model_history import validate_history

SESSION_ID = uuid.uuid4()

VALID_SUMMARY = (
    "## 目标\n完成用户请求\n"
    "## 关键事实\n用户问了两件事\n"
    "## 工具与结果\n调用过 ops.list_events，返回 3 条日志\n"
    "## 错误与未解决\n无未解决问题\n"
    "## 下一步\n给出结论\n"
)


def _event(
    sequence: int,
    event_type: EventType,
    *,
    payload: dict[str, object],
    task_id: uuid.UUID | None = None,
    correlation_id: str | None = None,
) -> AgentEvent:
    return AgentEvent.create(
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        task_id=task_id,
        event_type=event_type,
        payload=payload,
        correlation_id=correlation_id,
    ).with_sequence(sequence)


class _Store:
    def __init__(self, events: list[AgentEvent]) -> None:
        self.events = events
        self.appended: list[AgentEvent] = []

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        assert session_id == SESSION_ID
        assert tenant_id == "tenant-a"
        return list(self.events)

    async def append(self, event: AgentEvent) -> AgentEvent:
        self.appended.append(event)
        self.events.append(event)
        return event


class _Retriever:
    def __init__(
        self, events: list[AgentEvent] | None = None, error: Exception | None = None
    ) -> None:
        self.events = events or []
        self.error = error
        self.calls: list[dict[str, object]] = []

    async def retrieve(self, **kwargs: object) -> list[AgentEvent]:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.events


class _Compressor:
    def __init__(self, summary: str = VALID_SUMMARY, error: Exception | None = None) -> None:
        self.summary = summary
        self.error = error
        self.calls: list[list[object]] = []

    async def compress(
        self,
        messages: list[object],
        *,
        tenant_id: str,
        max_chars: int,
        max_tokens: int,
        max_attempts: int = 3,
    ) -> CompressionOutcome:
        del tenant_id, max_chars, max_tokens, max_attempts
        self.calls.append(list(messages))
        if self.error is not None:
            raise self.error
        return CompressionOutcome(summary=self.summary, attempts=1)


def _tight_window(**overrides: object) -> LoopConfig:
    """窗口小到 4 条短消息就会越过软阈值，方便驱动压缩路径。"""
    values: dict[str, object] = {
        "max_tokens_per_step": 1024,
        "context_window_tokens": 6000,
        "context_output_reserve_tokens": 3000,
        "context_safety_margin_tokens": 500,
        "context_recent_window": 1,
        "context_summary_max_chars": 4000,
    }
    values.update(overrides)
    return LoopConfig(**values)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_build_context_merges_retrieval_and_recent_events_by_sequence() -> None:
    task_one = uuid.uuid4()
    task_two = uuid.uuid4()
    # 中段塞满长文本：只有装不下时才允许用检索挑选。
    filler = "冗长的背景资料" * 600
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_one, payload={"content": "first"}),
        _event(2, EventType.MODEL_RESPONSE, task_id=task_one, payload={"content": "answer"}),
        _event(3, EventType.USER_MESSAGE, task_id=task_two, payload={"content": filler}),
        _event(4, EventType.MODEL_RESPONSE, task_id=task_two, payload={"content": filler}),
        _event(5, EventType.USER_MESSAGE, payload={"content": "second"}),
        _event(6, EventType.MODEL_RESPONSE, payload={"content": "latest"}),
    ]
    retriever = _Retriever(events=[events[0], events[1]])
    engine = ContextEngine(_Store(events), retriever)

    context = await engine.build(
        instructions="system instructions",
        model_config={},
        loop_config=_tight_window(context_recent_window=1),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="semantic rewrite",
        current_input="second",
    )

    assert [message.role for message in context.messages] == [
        MessageRole.SYSTEM,
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.USER,
        MessageRole.ASSISTANT,
    ]
    assert [message.content for message in context.messages] == [
        "system instructions",
        "first",
        "answer",
        "second",
        "latest",
    ]
    assert retriever.calls == [
        {
            "query": "semantic rewrite",
            "session_id": SESSION_ID,
            "tenant_id": "tenant-a",
            "max_sequence": 6,
            "top_k": 10,
        }
    ]


@pytest.mark.asyncio
async def test_build_context_replays_assistant_tool_calls_before_results() -> None:
    task_id = uuid.uuid4()
    events = [
        _event(
            1,
            EventType.USER_MESSAGE,
            task_id=task_id,
            payload={"content": "find the city"},
        ),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={
                "content": "",
                "finish_reason": "tool_calls",
                "tool_calls": [
                    {
                        "id": "call-b",
                        "type": "function",
                        "name": "time",
                        "arguments": {},
                    },
                    {
                        "id": "call-a",
                        "type": "function",
                        "name": "lookup",
                        "arguments": {"city": "Shanghai"},
                    },
                ],
                "reasoning_content": "planning",
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-a",
            payload={"tool_call_id": "call-a", "tool_name": "lookup", "output": "result-a"},
        ),
        _event(
            4,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-b",
            payload={"tool_call_id": "call-b", "tool_name": "time", "output": "result-b"},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="find the city",
        loop_config=LoopConfig(context_recent_window=4),
    )

    assert [message.role for message in messages] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.TOOL,
        MessageRole.TOOL,
    ]
    assistant = messages[1]
    assert [call.id for call in assistant.tool_calls] == ["call-b", "call-a"]
    assert assistant.reasoning_content == "planning"
    assert [message.tool_call_id for message in messages[2:]] == ["call-b", "call-a"]
    assert [message.content for message in messages[2:]] == ["result-b", "result-a"]


@pytest.mark.asyncio
async def test_legacy_task_created_event_is_replayed_as_user_message() -> None:
    task_id = uuid.uuid4()
    events = [
        _event(
            1,
            EventType.TASK_CREATED,
            task_id=task_id,
            payload={"input_message": "legacy input"},
        ),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={"content": "legacy answer"},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="legacy input",
        loop_config=LoopConfig(context_recent_window=2),
        current_input="legacy input",
    )

    assert [(message.role, message.content) for message in messages] == [
        (MessageRole.USER, "legacy input"),
        (MessageRole.ASSISTANT, "legacy answer"),
    ]


@pytest.mark.asyncio
async def test_retrieval_failure_keeps_the_whole_middle_window() -> None:
    """检索失败退回完整较早历史：不丢历史，宁可更大也不静默截断。"""
    events = [
        _event(i, EventType.USER_MESSAGE, payload={"content": f"message-{i}"}) for i in range(1, 4)
    ]
    retriever = _Retriever(error=RuntimeError("ES unavailable"))
    engine = ContextEngine(_Store(events), retriever)

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="message",
        loop_config=LoopConfig(context_recent_window=1, context_retrieval_top_k=1),
    )

    assert [message.content for message in messages] == [
        "message-1",
        "message-2",
        "message-3",
    ]


@pytest.mark.asyncio
async def test_retrieved_events_before_last_compaction_are_filtered_out() -> None:
    """摘要已覆盖的历史不能再以原文召回，否则同一段内容占两份窗口。"""
    filler = "冗长的背景资料" * 600
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "很旧的提问"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "很旧的回答"}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "中间提问"}),
        _event(4, EventType.USER_MESSAGE, payload={"content": filler}),
        _event(
            5,
            EventType.CONTEXT_COMPACTED,
            payload={"summary": VALID_SUMMARY, "compressed_to_sequence": 2},
        ),
        _event(6, EventType.USER_MESSAGE, payload={"content": "最新提问"}),
    ]
    # 自定义检索器不遵守下界时，ContextEngine 也必须再过滤一次。
    retriever = _Retriever(events=[events[0], events[2]])
    engine = ContextEngine(_Store(events), retriever)

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="提问",
        loop_config=_tight_window(context_recent_window=1),
    )

    # 检索覆盖完整历史，不再使用摘要序号作为召回下界。
    assert retriever.calls[0]["max_sequence"] == 6
    assert "min_sequence" not in retriever.calls[0]
    contents = [message.content for message in messages]
    assert contents[0] == VALID_SUMMARY.strip()
    assert contents[-1] == "最新提问"


@pytest.mark.asyncio
async def test_failed_task_tool_output_is_dropped_so_user_question_survives() -> None:
    """失败任务的大段工具输出不留在上下文里，但它每步的结论必须保留。"""
    failed_task = uuid.uuid4()
    followup_task = uuid.uuid4()
    huge_output = "检索结果" * 3000
    events = [
        _event(
            1,
            EventType.USER_MESSAGE,
            task_id=failed_task,
            payload={"content": "最近有日志报错吗"},
        ),
    ]
    for index in range(2, 8):
        call_id = f"call-{index}"
        events.append(
            _event(
                index * 10,
                EventType.MODEL_RESPONSE,
                task_id=failed_task,
                payload={
                    "content": f"第 {index} 步的判断",
                    "tool_calls": [{"id": call_id, "name": "ops.list_events", "arguments": "{}"}],
                },
            )
        )
        events.append(
            _event(
                index * 10 + 1,
                EventType.TOOL_RESULT,
                task_id=failed_task,
                correlation_id=call_id,
                payload={"output": huge_output},
            )
        )
    events.append(
        _event(99, EventType.TASK_FAILED, task_id=failed_task, payload={"error": "模型服务不可用"})
    )
    events.append(
        _event(100, EventType.USER_MESSAGE, task_id=followup_task, payload={"content": "继续"})
    )

    engine = ContextEngine(_Store(events), _Retriever())
    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="继续",
        loop_config=LoopConfig(context_recent_window=20),
        current_input="继续",
    )

    contents = [message.content for message in messages]
    assert contents[0] == "最近有日志报错吗"
    assert contents[-1] == "继续"
    assert messages[0].role == MessageRole.USER
    assert not any(message.role == MessageRole.TOOL for message in messages)
    assert "第 7 步的判断" in contents
    assert all(not message.tool_calls for message in messages)


@pytest.mark.asyncio
async def test_long_tool_result_is_sent_verbatim_below_the_trigger() -> None:
    """未接近窗口时一个字都不改：长工具结果原样进入上下文。"""
    task_id = uuid.uuid4()
    output = "状态:ok " + "正文" * 3000 + " 结尾标记:COMPLETE-42"
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_id, payload={"content": "读取"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={
                "content": "",
                "tool_calls": [
                    {
                        "id": "call-read",
                        "type": "function",
                        "name": "document.read_attachment",
                        "arguments": {"attachment_id": "att-1"},
                    }
                ],
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-read",
            payload={"tool_call_id": "call-read", "output": output},
        ),
        _event(4, EventType.MODEL_RESPONSE, task_id=task_id, payload={"content": "读完"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="读取",
        loop_config=LoopConfig(context_recent_window=20),
    )

    assert messages[2].content == output
    assert messages[1].tool_calls[0].args["attachment_id"] == "att-1"


@pytest.mark.asyncio
async def test_over_budget_context_raises_instead_of_trimming() -> None:
    """超出输入预算时明确失败，不裁剪任何历史。"""
    events = [
        _event(
            1,
            EventType.USER_MESSAGE,
            payload={"content": "很长的问题" * 20_000},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())
    loop_config = LoopConfig(
        context_window_tokens=8192,
        context_output_reserve_tokens=4096,
        context_safety_margin_tokens=1024,
        context_recent_window=10,
    )

    with pytest.raises(ContextCompressionError) as excinfo:
        await engine.build_context(
            session_id=SESSION_ID,
            tenant_id="tenant-a",
            query="很长的问题",
            loop_config=loop_config,
        )

    assert excinfo.value.stage == "budget"


@pytest.mark.asyncio
async def test_invalid_tool_pairing_raises_instead_of_dropping() -> None:
    """事实源里缺了配对就必须显式失败，不能悄悄把半组消息扔掉。"""
    events = [
        _event(1, EventType.TOOL_RESULT, correlation_id="call-x", payload={"output": "孤立结果"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    with pytest.raises(ValueError, match="orphan"):
        await engine.build_context(
            session_id=SESSION_ID,
            tenant_id="tenant-a",
            query="",
            loop_config=LoopConfig(),
        )


@pytest.mark.asyncio
async def test_retrieved_compaction_event_is_not_added_twice() -> None:
    """摘要由 build_context 单独添加，检索召回的同一摘要必须排除。"""
    events = [
        _event(1, EventType.CONTEXT_COMPACTED, payload={"summary": VALID_SUMMARY}),
        _event(2, EventType.USER_MESSAGE, payload={"content": "旧问题" * 900}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "当前问题"}),
    ]

    class _RetrieverWithCompaction(_Retriever):
        async def retrieve(self, **kwargs: Any) -> list[AgentEvent]:
            del kwargs
            return [events[0], events[1]]

    engine = ContextEngine(_Store(events), _RetrieverWithCompaction())
    context = await engine.build(
        instructions="",
        model_config={},
        loop_config=_tight_window(),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="当前问题",
        current_input="当前问题",
        events=events,
    )
    assert [message.content for message in context.messages].count(VALID_SUMMARY.strip()) == 1


@pytest.mark.asyncio
async def test_compress_context_writes_accumulable_summary_event() -> None:
    """越过软阈值时写入 CONTEXT_COMPACTED，payload 记录来源区间供审计。"""
    events: list[AgentEvent] = []
    sequence = 1
    for index in range(4):
        task_id = uuid.uuid4()
        events.append(
            _event(
                sequence,
                EventType.USER_MESSAGE,
                task_id=task_id,
                payload={"content": f"第{index + 1}轮：" + "详细描述" * 200},
            )
        )
        events.append(
            _event(
                sequence + 1,
                EventType.MODEL_RESPONSE,
                task_id=task_id,
                payload={"content": f"结论{index}"},
            )
        )
        sequence += 2

    store = _Store(events)
    compressor = _Compressor()
    engine = ContextEngine(store, _Retriever(), compressor)
    loop_config = _tight_window()

    compressed = await engine.compress_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="结论",
        loop_config=loop_config,
        current_input="继续",
        events=events,
    )

    assert isinstance(compressed, ContextCompressionResult)
    assert compressed.event is store.appended[0]
    assert compressed.compressed_to_sequence == 6
    compaction = store.appended[0]
    assert compaction.payload["summary"] == VALID_SUMMARY.strip()
    assert compaction.payload["compressed_from_sequence"] == 1
    assert compaction.payload["compressed_to_sequence"] == 6
    assert compaction.payload["previous_compaction_sequence"] is None
    assert compressor.calls


@pytest.mark.asyncio
async def test_second_compression_includes_previous_summary() -> None:
    """累积摘要：新摘要的输入必须包含上一条 compaction 的摘要。"""
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "旧问题" * 900}),
        _event(2, EventType.CONTEXT_COMPACTED, payload={"summary": VALID_SUMMARY}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "新问题" * 900}),
        _event(4, EventType.MODEL_RESPONSE, payload={"content": "新回答"}),
        _event(5, EventType.USER_MESSAGE, payload={"content": "继续"}),
    ]
    store = _Store(events)
    compressor = _Compressor()
    engine = ContextEngine(store, _Retriever(), compressor)

    compressed = await engine.compress_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="继续",
        loop_config=_tight_window(),
        current_input="继续",
        events=events,
    )

    assert isinstance(compressed, ContextCompressionResult)
    first_call = compressor.calls[0]
    assert first_call[0].role == MessageRole.SYSTEM
    assert VALID_SUMMARY.strip() in first_call[0].content
    compaction = store.appended[0]
    assert compaction.payload["previous_compaction_sequence"] == 2
    assert compaction.payload["compressed_from_sequence"] == 3


@pytest.mark.asyncio
async def test_compress_context_skips_below_trigger() -> None:
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "你好"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "在"}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "继续"}),
    ]
    store = _Store(events)
    compressor = _Compressor()
    engine = ContextEngine(store, _Retriever(), compressor)

    compressed = await engine.compress_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="继续",
        loop_config=LoopConfig(context_recent_window=1),
        events=events,
    )

    assert compressed is None
    assert compressor.calls == []
    assert store.appended == []


@pytest.mark.asyncio
async def test_missing_compressor_raises_unavailable() -> None:
    events = []
    sequence = 1
    for index in range(4):
        events.append(
            _event(
                sequence,
                EventType.USER_MESSAGE,
                payload={"content": f"第{index + 1}轮：" + "详细描述" * 200},
            )
        )
        events.append(
            _event(sequence + 1, EventType.MODEL_RESPONSE, payload={"content": f"结论{index}"})
        )
        sequence += 2

    engine = ContextEngine(_Store(events), _Retriever())

    with pytest.raises(ContextCompressionError) as excinfo:
        await engine.compress_context(
            session_id=SESSION_ID,
            tenant_id="tenant-a",
            query="结论",
            loop_config=_tight_window(),
            events=events,
        )

    assert excinfo.value.stage == "unavailable"


@pytest.mark.asyncio
async def test_compressor_failure_propagates_and_writes_nothing() -> None:
    events = []
    sequence = 1
    for index in range(4):
        events.append(
            _event(
                sequence,
                EventType.USER_MESSAGE,
                payload={"content": f"第{index + 1}轮：" + "详细描述" * 200},
            )
        )
        events.append(
            _event(sequence + 1, EventType.MODEL_RESPONSE, payload={"content": f"结论{index}"})
        )
        sequence += 2

    store = _Store(events)
    compressor = _Compressor(
        error=ContextCompressionError("摘要失败", stage="summarize", attempts=3)
    )
    engine = ContextEngine(store, _Retriever(), compressor)

    with pytest.raises(ContextCompressionError):
        await engine.compress_context(
            session_id=SESSION_ID,
            tenant_id="tenant-a",
            query="结论",
            loop_config=_tight_window(),
            events=events,
        )

    assert store.appended == []


@pytest.mark.asyncio
async def test_summary_that_does_not_fit_the_budget_raises() -> None:
    """摘要之后仍超预算时失败：不接受「压了但没用」的结果。"""
    events: list[AgentEvent] = []
    sequence = 1
    for index in range(3):
        events.append(
            _event(
                sequence,
                EventType.USER_MESSAGE,
                payload={"content": f"第{index + 1}轮：" + "详细描述" * 200},
            )
        )
        events.append(
            _event(sequence + 1, EventType.MODEL_RESPONSE, payload={"content": f"结论{index}"})
        )
        sequence += 2
    events.append(_event(sequence, EventType.USER_MESSAGE, payload={"content": "最近一轮" * 5000}))

    store = _Store(events)
    engine = ContextEngine(store, _Retriever(), _Compressor())

    with pytest.raises(ContextCompressionError) as excinfo:
        await engine.compress_context(
            session_id=SESSION_ID,
            tenant_id="tenant-a",
            query="最近一轮",
            loop_config=_tight_window(),
            events=events,
        )

    assert excinfo.value.stage == "budget"
    assert store.appended == []


@pytest.mark.asyncio
async def test_events_after_compacted_prefix_survive_next_turn() -> None:
    """摘要只覆盖 compressed_to 之前；压缩时保留的最近窗口必须继续进上下文。

    回归：此前把「压缩事件之前的全部事件」都当成已覆盖，这些既没进摘要、
    又不在最终上下文里的历史被静默丢掉，模型只能回答「未知」。
    """
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "很旧的提问"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "很旧的回答"}),
        _event(
            3,
            EventType.USER_MESSAGE,
            payload={"content": "关键事实：合同编号 HT-2026-0917"},
        ),
        _event(4, EventType.MODEL_RESPONSE, payload={"content": "已记录"}),
        _event(
            5,
            EventType.CONTEXT_COMPACTED,
            payload={
                "summary": VALID_SUMMARY,
                "compressed_from_sequence": 1,
                "compressed_to_sequence": 2,
            },
        ),
        _event(6, EventType.USER_MESSAGE, payload={"content": "合同编号是多少"}),
    ]
    retriever = _Retriever(events=[events[2], events[3]])
    engine = ContextEngine(_Store(events), retriever)

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="合同编号",
        loop_config=LoopConfig(context_recent_window=1),
    )

    # 预算装得下就整段发送：不需要靠检索，也就不会因为漏召回而丢事实。
    assert retriever.calls == []
    contents = [message.content for message in messages]
    assert contents[0] == VALID_SUMMARY.strip()
    assert "很旧的提问" not in contents
    assert any("HT-2026-0917" in content for content in contents)


@pytest.mark.asyncio
async def test_build_context_after_compaction_starts_with_summary() -> None:
    events = [
        _event(1, EventType.CONTEXT_COMPACTED, payload={"summary": VALID_SUMMARY}),
        _event(2, EventType.USER_MESSAGE, payload={"content": "继续"}),
        _event(3, EventType.MODEL_RESPONSE, payload={"content": "在"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="继续",
        loop_config=LoopConfig(context_recent_window=5),
    )

    assert messages[0].role == MessageRole.SYSTEM
    assert messages[0].content == VALID_SUMMARY.strip()
    validate_history(messages)


@pytest.mark.asyncio
async def test_instructions_are_sent_as_first_system_message() -> None:
    """Session 指令必须进入发给模型的消息：它不在事件流里，只能由 build 拼入。"""
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "你好"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "在"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    context = await engine.build(
        instructions="你是文档助手，只依据工具结果作答。",
        model_config={},
        loop_config=LoopConfig(),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="你好",
    )

    assert context.messages[0].role == MessageRole.SYSTEM
    assert context.messages[0].content == "你是文档助手，只依据工具结果作答。"
    assert [message.content for message in context.messages[1:]] == ["你好", "在"]


@pytest.mark.asyncio
async def test_platform_instructions_precede_session_instructions() -> None:
    """平台规则和 Session 规则分层，平台规则始终在前。"""
    events = [_event(1, EventType.USER_MESSAGE, payload={"content": "你好"})]
    engine = ContextEngine(_Store(events), _Retriever())

    context = await engine.build(
        platform_instructions="平台规则",
        instructions="本次会话规则",
        model_config={},
        loop_config=LoopConfig(),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="你好",
    )

    assert [(message.role, message.content) for message in context.messages[:2]] == [
        (MessageRole.SYSTEM, "平台规则"),
        (MessageRole.SYSTEM, "本次会话规则"),
    ]


@pytest.mark.asyncio
async def test_blank_platform_and_session_instructions_are_omitted() -> None:
    events = [_event(1, EventType.USER_MESSAGE, payload={"content": "你好"})]
    engine = ContextEngine(_Store(events), _Retriever())

    context = await engine.build(
        platform_instructions="  ",
        instructions="\n",
        model_config={},
        loop_config=LoopConfig(),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="你好",
    )

    assert all(message.role != MessageRole.SYSTEM for message in context.messages)


@pytest.mark.asyncio
async def test_empty_instructions_add_no_system_message() -> None:
    """未配置指令时不插入空 system 消息，避免污染上下文。"""
    events = [_event(1, EventType.USER_MESSAGE, payload={"content": "你好"})]
    engine = ContextEngine(_Store(events), _Retriever())

    context = await engine.build(
        instructions="   ",
        model_config={},
        loop_config=LoopConfig(),
        run_id=uuid.uuid4(),
        tenant_id="tenant-a",
        session_id=SESSION_ID,
        query="你好",
    )

    assert all(message.role != MessageRole.SYSTEM for message in context.messages)
