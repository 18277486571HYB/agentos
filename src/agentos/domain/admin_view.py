"""平台管理控制台的读模型（运行监控 / 事件查询的投影视图）。

规则：只依赖 stdlib 纯类型，禁止引入框架或基础设施依赖。
这些视图是管理控制台的只读投影，不承载业务不变量：
- 预览字段（payload_preview / input_preview / output_preview）在持久层
  已截断，本层不做二次裁剪，保证「出库即终态」。
- AdminPageView 是统一的分页外壳：items 为当前页数据，total 为过滤后
  （分页前）的总行数，空页时 total 为 0。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Generic, TypeVar

_T = TypeVar("_T")


@dataclass(frozen=True, slots=True)
class AdminPageView(Generic[_T]):
    """管理查询的分页结果外壳。"""

    items: list[_T]
    total: int


@dataclass(frozen=True, slots=True)
class AdminSessionSummary:
    """Session 列表项（管理视角，不含 config/metadata 详情）。"""

    id: uuid.UUID
    user_id: str
    title: str
    status: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class AdminTaskSummary:
    """Task 列表项：输入/输出消息为截断预览（≤200 字符）。"""

    id: uuid.UUID
    session_id: uuid.UUID
    agent_run_id: uuid.UUID | None
    status: str
    input_preview: str | None
    output_preview: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True, slots=True)
class AdminRunSummary:
    """AgentRun 列表项（含 metadata，供排障）。"""

    id: uuid.UUID
    agent_id: str
    status: str
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True, slots=True)
class EventUsageFacts:
    """单条事件里可直接展示的用量事实（来自 payload 的既有字段）。

    这些字段只是把事件 payload 里已经存在的计量信息提出来，方便日志列表
    不经正文就能显示「这一步花了多少 / 调用了什么」，不引入新的计费语义：

    - ``usage_recorded`` 事件带 token 与费用（``cost_micro_usd`` 可能未知）；
    - 工具事件带工具名、``operation_id`` 与最终状态；
    - 其余事件全部为 None。
    """

    cost_micro_usd: int | None = None
    cost_status: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    model_id: str | None = None
    tool_name: str | None = None
    tool_status: str | None = None
    operation_id: str | None = None
    request_id: str | None = None

    @property
    def is_empty(self) -> bool:
        return not any(
            value is not None
            for value in (
                self.cost_micro_usd,
                self.cost_status,
                self.input_tokens,
                self.output_tokens,
                self.total_tokens,
                self.model_id,
                self.tool_name,
                self.tool_status,
                self.operation_id,
                self.request_id,
            )
        )


@dataclass(frozen=True, slots=True)
class EventToolCall:
    """model_response 里模型发起的一次工具调用（含参数）。"""

    call_id: str | None = None
    name: str | None = None
    arguments: str | None = None  # JSON 文本原样，便于原样展示


@dataclass(frozen=True, slots=True)
class EventToolDetail:
    """单条事件里的工具执行细节。

    ``calls`` 是模型这一轮发起的调用（参数在 model_response 里）；
    ``output`` / ``error`` 是工具真正执行后的结果（在 tool_result / tool_error 里）。
    列表把两者按时间顺序排出来，就是一条可读的工具调用日志。
    """

    calls: tuple[EventToolCall, ...] = ()
    name: str | None = None
    call_id: str | None = None
    call_index: int | None = None
    #: 该工具在本次请求（同一 task）里的第几次调用，从 1 开始。
    call_ordinal: int | None = None
    output: str | None = None
    error: str | None = None
    operation_id: str | None = None
    status: str | None = None

    @property
    def is_empty(self) -> bool:
        return (
            not self.calls
            and self.name is None
            and self.call_id is None
            and self.call_index is None
            and self.call_ordinal is None
            and self.output is None
            and self.error is None
            and self.operation_id is None
            and self.status is None
        )


@dataclass(frozen=True, slots=True)
class AdminEventSummary:
    """事件列表项：payload_preview 为 payload 文本的截断（≤512 字符）。

    payload_size 是 payload 全文的字符数，供调用方在不取正文的前提下判断
    是否需要 ops.get_event 细看——预览被截断时，长度差异是唯一的信号。

    ``usage`` 是这条调用的计量事实（token / 费用 / 模型）；
    ``tool`` 是工具执行细节（参数 / 输出 / 错误 / operation_id）；
    ``task_status`` / ``task_error`` 来自 tasks 表，让每条日志都能回答
    「这个请求最后成功了吗」。
    """

    id: uuid.UUID
    session_id: uuid.UUID
    sequence: int
    event_type: str
    occurred_at: datetime
    payload_preview: str
    payload_size: int = 0
    usage: EventUsageFacts | None = None
    task_id: uuid.UUID | None = None
    task_status: str | None = None
    task_error: str | None = None
    tool: EventToolDetail | None = None
