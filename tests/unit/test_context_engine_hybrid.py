from __future__ import annotations

import uuid

import pytest

from agentos.application.context_engine import ContextEngine
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole
from agentos.domain.model_history import validate_history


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


SESSION_ID = uuid.uuid4()


class _Store:
    def __init__(self, events: list[AgentEvent]) -> None:
        self.events = events

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        assert session_id == SESSION_ID
        assert tenant_id == "tenant-a"
        return self.events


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


@pytest.mark.asyncio
async def test_build_context_merges_retrieval_and_recent_events_by_sequence() -> None:
    task_one = uuid.uuid4()
    task_two = uuid.uuid4()
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_one, payload={"content": "first"}),
        _event(2, EventType.MODEL_RESPONSE, task_id=task_one, payload={"content": "answer"}),
        _event(3, EventType.USER_MESSAGE, task_id=task_two, payload={"content": "second"}),
        _event(4, EventType.MODEL_RESPONSE, task_id=task_two, payload={"content": "latest"}),
    ]
    retriever = _Retriever(events=[events[0], events[1], events[2]])
    engine = ContextEngine(_Store(events), retriever)

    context = await engine.build(
        instructions="system instructions",
        model_config={},
        loop_config=LoopConfig(context_recent_window=1),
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
            "max_sequence": 2,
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
async def test_retrieval_failure_keeps_recent_and_middle_fallback() -> None:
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

    assert [message.content for message in messages] == ["message-2", "message-3"]


@pytest.mark.asyncio
async def test_failed_task_tool_output_is_dropped_so_user_question_survives_budget() -> None:
    """失败任务的大段工具输出不能挤掉用户最初的提问。

    回归场景：用户问一句 → 任务跑了十几步检索后失败 → 用户只说「继续」。
    若失败任务的工具结果全部留在上下文里，预算裁剪会把最开始那条用户消息
    挤出窗口，模型只能看到一串 assistant 和「继续」，于是回复「没有上下文」。
    """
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
        loop_config=LoopConfig(max_context_chars=20_000, context_recent_window=20),
        current_input="继续",
    )

    contents = [message.content for message in messages]
    # 最初的提问必须还在，且上下文以用户消息开头。
    assert contents[0] == "最近有日志报错吗"
    assert contents[-1] == "继续"
    assert messages[0].role == MessageRole.USER
    # 失败任务的工具结果被丢弃，模型自己的结论保留。
    assert not any(message.role == MessageRole.TOOL for message in messages)
    assert "第 7 步的判断" in contents
    # 每条 assistant 都不再引用已丢弃的工具调用，避免出现孤立配对。
    assert all(not message.tool_calls for message in messages)


@pytest.mark.asyncio
async def test_budget_trim_keeps_previous_user_turn_when_it_fits() -> None:
    """预算只够一段时，从上一个用户轮次起保留，而不是从中间截断。"""
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "上一个问题"}),
        _event(2, EventType.MODEL_RESPONSE, payload={"content": "上一条回答"}),
        _event(3, EventType.USER_MESSAGE, payload={"content": "继续"}),
        _event(4, EventType.MODEL_RESPONSE, payload={"content": "这一条回答"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="继续",
        loop_config=LoopConfig(max_context_chars=1000, context_recent_window=20),
        current_input="继续",
    )

    assert [message.content for message in messages] == [
        "上一个问题",
        "上一条回答",
        "继续",
        "这一条回答",
    ]


@pytest.mark.asyncio
async def test_budget_trim_never_drops_current_user_message() -> None:
    """单轮就超预算时，丢弃轮内工具组也要保住用户消息本身。"""
    call_id = "call-1"
    events = [
        _event(1, EventType.USER_MESSAGE, payload={"content": "当前问题"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            payload={
                "content": "查一下",
                "tool_calls": [{"id": call_id, "name": "ops.list_events", "arguments": "{}"}],
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            correlation_id=call_id,
            payload={"output": "结果" * 5000},
        ),
        _event(4, EventType.MODEL_RESPONSE, payload={"content": "最终答复"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="当前问题",
        loop_config=LoopConfig(max_context_chars=1000, context_recent_window=20),
        current_input="当前问题",
    )

    assert messages[0].role == MessageRole.USER
    assert messages[0].content == "当前问题"
    assert messages[-1].content == "最终答复"


@pytest.mark.asyncio
async def test_oversized_tool_group_is_projected_and_kept_in_context() -> None:
    """超大工具组压缩为摘要：配对保留、短参数保留、长内容标注原长。

    回归场景：模型把整篇文档塞进 document.write_text 的 content 参数，
    又把一次全文查询结果原样留在历史里。不压缩时这一组就超过预算，随后
    被整组裁掉，模型再也看不到「刚才做过什么」。
    """
    task_id = uuid.uuid4()
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_id, payload={"content": "写方案"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={
                "content": "",
                "tool_calls": [
                    {
                        "id": "call-write",
                        "type": "function",
                        "name": "document.write_text",
                        "arguments": {"display_name": "方案.md", "content": "正文" * 5000},
                    }
                ],
                "reasoning_content": "先写文件",
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-write",
            payload={
                "tool_call_id": "call-write",
                "tool_name": "document.write_text",
                "output": "结果" * 5000,
            },
        ),
        _event(4, EventType.MODEL_RESPONSE, task_id=task_id, payload={"content": "已生成"}),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="写方案",
        loop_config=LoopConfig(max_context_chars=20000, context_recent_window=20),
    )

    assert [message.role for message in messages] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.TOOL,
        MessageRole.ASSISTANT,
    ]
    call = messages[1].tool_calls[0]
    assert call.id == "call-write"
    assert call.args["display_name"] == "方案.md"
    assert "原长 10000 字符" in call.args["content"]
    assert messages[1].reasoning_content is None
    assert messages[2].tool_call_id == "call-write"
    assert "原长 10000 字符" in messages[2].content


@pytest.mark.asyncio
async def test_small_tool_group_is_not_projected() -> None:
    task_id = uuid.uuid4()
    events = [
        _event(1, EventType.USER_MESSAGE, task_id=task_id, payload={"content": "几点了"}),
        _event(
            2,
            EventType.MODEL_RESPONSE,
            task_id=task_id,
            payload={
                "content": "",
                "tool_calls": [{"id": "call-time", "name": "time.now", "arguments": {}}],
                "reasoning_content": "直接调用",
            },
        ),
        _event(
            3,
            EventType.TOOL_RESULT,
            task_id=task_id,
            correlation_id="call-time",
            payload={"tool_call_id": "call-time", "output": "2026-10-22T10:00:00Z"},
        ),
    ]
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="几点了",
        loop_config=LoopConfig(max_context_chars=20000, context_recent_window=20),
    )

    assert messages[1].reasoning_content == "直接调用"
    assert messages[2].content == "2026-10-22T10:00:00Z"


@pytest.mark.asyncio
async def test_many_oversized_groups_keep_all_calls_and_conclusions() -> None:
    """多组超大工具结果投影后预算仍有余：整段历史保留，不因锚点硬切只剩最后一轮。

    回归场景：连续读取多份大文档，每组都超过投影阈值。旧逻辑把投影后的
    历史仍按「倒数第二个用户消息」硬切，预算余量被浪费，模型被追问前面
    几份文档的结论时只能重新调工具。
    """
    events: list[AgentEvent] = []
    sequence = 1
    for index in range(8):
        task_id = uuid.uuid4()
        call_id = f"call-{index}"
        events.extend(
            [
                _event(
                    sequence,
                    EventType.USER_MESSAGE,
                    task_id=task_id,
                    payload={"content": f"第{index + 1}轮"},
                ),
                _event(
                    sequence + 1,
                    EventType.MODEL_RESPONSE,
                    task_id=task_id,
                    payload={
                        "content": "",
                        "tool_calls": [
                            {
                                "id": call_id,
                                "type": "function",
                                "name": "document.read_attachment",
                                "arguments": {
                                    "attachment_id": f"att-{index}",
                                    "display_name": f"文档{index + 1}.docx",
                                },
                            }
                        ],
                    },
                ),
                _event(
                    sequence + 2,
                    EventType.TOOL_RESULT,
                    task_id=task_id,
                    correlation_id=call_id,
                    payload={
                        "tool_call_id": call_id,
                        "tool_name": "document.read_attachment",
                        "output": "正文" * 8000,
                    },
                ),
                _event(
                    sequence + 3,
                    EventType.MODEL_RESPONSE,
                    task_id=task_id,
                    payload={"content": f"结论{index}"},
                ),
            ]
        )
        sequence += 4
    events.append(
        _event(sequence, EventType.USER_MESSAGE, payload={"content": "每份文档的结论？"})
    )
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="每份文档的结论？",
        loop_config=LoopConfig(max_context_chars=24000, context_recent_window=100),
    )

    validate_history(messages)
    assert messages[0].role == MessageRole.USER
    assert messages[0].content == "第1轮"
    assert messages[-1].content == "每份文档的结论？"
    attachment_ids = [
        call.args["attachment_id"] for message in messages for call in message.tool_calls
    ]
    assert attachment_ids == [f"att-{index}" for index in range(8)]
    conclusions = [
        message.content
        for message in messages
        if message.role == MessageRole.ASSISTANT and message.content.startswith("结论")
    ]
    assert conclusions == [f"结论{index}" for index in range(8)]


@pytest.mark.asyncio
async def test_medium_groups_accumulating_over_budget_are_projected_not_dropped() -> None:
    """单组不到投影阈值但累积超预算：压缩历史工具组，而不是整段丢弃。"""
    events: list[AgentEvent] = []
    sequence = 1
    for index in range(10):
        task_id = uuid.uuid4()
        call_id = f"call-{index}"
        events.extend(
            [
                _event(
                    sequence,
                    EventType.USER_MESSAGE,
                    task_id=task_id,
                    payload={"content": f"第{index + 1}轮"},
                ),
                _event(
                    sequence + 1,
                    EventType.MODEL_RESPONSE,
                    task_id=task_id,
                    payload={
                        "content": "",
                        "tool_calls": [
                            {
                                "id": call_id,
                                "type": "function",
                                "name": "ops.list_events",
                                "arguments": {"attachment_id": f"att-{index}"},
                            }
                        ],
                    },
                ),
                _event(
                    sequence + 2,
                    EventType.TOOL_RESULT,
                    task_id=task_id,
                    correlation_id=call_id,
                    payload={"tool_call_id": call_id, "output": "中" * 5000},
                ),
                _event(
                    sequence + 3,
                    EventType.MODEL_RESPONSE,
                    task_id=task_id,
                    payload={"content": f"结论{index}"},
                ),
            ]
        )
        sequence += 4
    events.append(_event(sequence, EventType.USER_MESSAGE, payload={"content": "全部结论？"}))
    engine = ContextEngine(_Store(events), _Retriever())

    messages = await engine.build_context(
        session_id=SESSION_ID,
        tenant_id="tenant-a",
        query="全部结论？",
        loop_config=LoopConfig(max_context_chars=24000, context_recent_window=100),
    )

    validate_history(messages)
    assert messages[0].role == MessageRole.USER
    assert messages[0].content == "第1轮"
    attachment_ids = [
        call.args["attachment_id"] for message in messages for call in message.tool_calls
    ]
    assert attachment_ids == [f"att-{index}" for index in range(10)]


@pytest.mark.asyncio
async def test_projected_result_keeps_both_head_and_tail() -> None:
    """压缩工具结果时保留首尾：结构化字段和结论常压在结果末尾。"""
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
                    {"id": "call-read", "type": "function", "name": "document.read_attachment",
                     "arguments": {"attachment_id": "att-1"}}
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
        query="继续",
        loop_config=LoopConfig(max_context_chars=20000, context_recent_window=20),
    )

    content = messages[2].content
    assert "状态:ok" in content
    assert "COMPLETE-42" in content
    assert f"原长 {len(output)} 字符" in content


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
