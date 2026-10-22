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
class AdminEventSummary:
    """事件列表项：payload_preview 为 payload 文本的截断（≤512 字符）。

    payload_size 是 payload 全文的字符数，供调用方在不取正文的前提下判断
    是否需要 ops.get_event 细看——预览被截断时，长度差异是唯一的信号。
    """

    id: uuid.UUID
    session_id: uuid.UUID
    sequence: int
    event_type: str
    occurred_at: datetime
    payload_preview: str
    payload_size: int = 0
