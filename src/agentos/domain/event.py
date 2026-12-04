"""AgentEvent 领域实体：Agent 执行过程的事实记录层。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - Event 一旦写入，永久不可删除、不可修改（append-only）。
  - id、tenant_id、session_id、task_id、occurred_at 在整个生命周期内不变。
  - sequence 由 EventStore 追加写入时赋值，创建时为 None。
  - schema_version 标记 payload 格式，消费方据此兼容处理。
  - Event Log 是恢复、Replay、Audit 和 Context 重建的唯一可信来源。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class EventType(StrEnum):
    """Agent 执行过程中可记录的事件类型。

    新增事件类型必须向后兼容；
    消费方应对未知类型采用 skip 策略，不得抛出硬错误。
    """

    # ── 用户交互 ──────────────────────────────────────────────────────────
    USER_MESSAGE = "user_message"

    # ── Agent / Session 生命周期 ──────────────────────────────────────────
    SESSION_CREATED = "session_created"
    SESSION_RESUMED = "session_resumed"
    SESSION_ARCHIVED = "session_archived"

    # ── Run 生命周期（append-only 事实，供恢复与 Replay 使用） ────────────
    RUN_CREATED = "run_created"
    RUN_STARTED = "run_started"
    RUN_COMPLETED = "run_completed"
    RUN_FAILED = "run_failed"
    RUN_CANCELLED = "run_cancelled"
    RUN_RECOVERED = "run_recovered"  # 从崩溃或租约丢失中恢复

    # ── Step 生命周期 ─────────────────────────────────────────────────────
    STEP_STARTED = "step_started"
    STEP_COMPLETED = "step_completed"
    STEP_FAILED = "step_failed"

    # ── Task 生命周期 ─────────────────────────────────────────────────────
    TASK_CREATED = "task_created"
    TASK_STARTED = "task_started"
    TASK_PAUSED = "task_paused"
    TASK_RESUMED = "task_resumed"
    TASK_COMPLETED = "task_completed"
    TASK_FAILED = "task_failed"
    TASK_CANCELLED = "task_cancelled"

    # ── 模型调用 ──────────────────────────────────────────────────────────
    MODEL_REQUEST = "model_request"
    MODEL_RESPONSE = "model_response"
    MODEL_STREAM_DELTA = "model_stream_delta"

    # ── 工具调用 ──────────────────────────────────────────────────────────
    TOOL_CALL = "tool_call"
    TOOL_RESULT = "tool_result"
    TOOL_ERROR = "tool_error"

    # ── 用量记录 ──────────────────────────────────────────────────────────
    USAGE_RECORDED = "usage_recorded"

    # ── 权限 ──────────────────────────────────────────────────────────────
    PERMISSION_REQUESTED = "permission_requested"
    PERMISSION_GRANTED = "permission_granted"
    PERMISSION_DENIED = "permission_denied"

    # ── 工具执行审批（human-in-the-loop） ─────────────────────────────────
    # 与 PERMISSION_* 的区别：PERMISSION 描述"有没有权限"的静态结论，
    # APPROVAL 描述"高危工具执行前等人裁决"的交互流程。
    APPROVAL_REQUESTED = "approval_requested"
    APPROVAL_DECIDED = "approval_decided"

    # ── Context ───────────────────────────────────────────────────────────
    CONTEXT_COMPACTED = "context_compacted"

    # ── 错误与重试 ────────────────────────────────────────────────────────
    RETRY = "retry"
    ERROR = "error"

    # ── Agent 自身 ────────────────────────────────────────────────────────
    AGENT_STARTED = "agent_started"
    AGENT_STOPPED = "agent_stopped"


# 当前 schema 版本；每次修改 AgentEvent 结构时递增并更新消费方兼容代码
_CURRENT_SCHEMA_VERSION = 1


@dataclass(frozen=True, slots=True)
class AgentEvent:
    """Agent 执行过程中的单条不可变事实记录。

    字段说明：
    - sequence：在同一 session 的事件流中单调递增，由 EventStore 追加时赋值；
      创建时为 None，写入后由存储层返回带 sequence 的副本。
    - schema_version：标记 payload 格式版本，消费方据此做兼容处理。
    - correlation_id：将 TOOL_CALL 与 TOOL_RESULT 等配对。
    - step_index：AgentLoop 步骤编号，供 Replay 和恢复定位。

    append-only 规则：
    - 不得修改已写入的 Event。
    - 不得因 Context 压缩而删除 Event。
    """

    id: uuid.UUID
    tenant_id: str
    session_id: uuid.UUID
    task_id: uuid.UUID | None  # SESSION_CREATED 等不属于特定 Task 的事件可为 None
    event_type: EventType
    payload: dict[str, Any]  # 结构由 event_type 决定，消费方按版本解析
    schema_version: int  # payload 格式版本号，当前为 1
    sequence: int | None  # session 事件流中的单调序号；None 表示尚未写入
    step_index: int | None  # AgentLoop 步骤编号；非 Loop 事件为 None
    correlation_id: str | None  # 关联 ID；将 TOOL_CALL 与 TOOL_RESULT 配对
    occurred_at: datetime

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
        task_id: uuid.UUID | None = None,
        step_index: int | None = None,
        correlation_id: str | None = None,
    ) -> AgentEvent:
        """工厂方法：创建待写入的新 Event；sequence 由 EventStore 赋值。"""
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            session_id=session_id,
            task_id=task_id,
            event_type=event_type,
            payload=payload or {},
            schema_version=_CURRENT_SCHEMA_VERSION,
            sequence=None,
            step_index=step_index,
            correlation_id=correlation_id,
            occurred_at=datetime.now(UTC),
        )

    def with_sequence(self, sequence: int) -> AgentEvent:
        """EventStore 写入后调用，返回携带 sequence 的新不可变副本。"""
        return AgentEvent(
            id=self.id,
            tenant_id=self.tenant_id,
            session_id=self.session_id,
            task_id=self.task_id,
            event_type=self.event_type,
            payload=self.payload,
            schema_version=self.schema_version,
            sequence=sequence,
            step_index=self.step_index,
            correlation_id=self.correlation_id,
            occurred_at=self.occurred_at,
        )

    @property
    def is_terminal_task_event(self) -> bool:
        """是否为表示 Task 终态的事件类型。"""
        return self.event_type in {
            EventType.TASK_COMPLETED,
            EventType.TASK_FAILED,
            EventType.TASK_CANCELLED,
        }

    @property
    def is_persisted(self) -> bool:
        """是否已由 EventStore 写入（sequence 已赋值）。"""
        return self.sequence is not None
