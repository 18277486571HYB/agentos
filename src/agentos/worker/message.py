"""Queue 消息信封与相关常量。

规则：
- 消息信封只依赖 stdlib 和纯类型，禁止引入任何 Queue SDK 依赖。
- schema_version 字段保证向后兼容；消费方应对未知 action 采用 skip 策略。
- tenant_id 和 run_id 是消息路由和多租户隔离的基础字段，不得省略。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from agentos.domain.trace_context import current_trace_id


class TaskAction(StrEnum):
    """Task 消息动作类型。消费方对未知类型应采用 skip 策略，不得抛硬错误。"""

    EXECUTE_TASK = "execute_task"  # 触发 Worker 执行 Task
    CANCEL_TASK = "cancel_task"  # 通知 Worker 取消正在执行的 Task
    RECOVER_TASK = "recover_task"  # 恢复崩溃或租约超时的 Task


class RetryPolicy(StrEnum):
    """消息重试策略语义。"""

    RETRYABLE = "retryable"  # 明确可重试（网络抖动、临时故障）
    NON_RETRYABLE = "non_retryable"  # 明确不可重试（参数非法、资源不存在）
    UNKNOWN_SIDE_EFFECT = "unknown_side_effect"  # 副作用已发出但结果未知，禁止重试


@dataclass(frozen=True, slots=True)
class TaskMessage:
    """Queue 消息的统一信封格式。

    schema_version 变更时消费方可按版本做兼容处理；
    idempotency_key 由 Producer 生成，保证同一次 Task 触发只处理一次。
    payload 存储与 action 相关的业务字段，结构由 action 类型决定。
    """

    message_id: str  # 消息唯一 ID（UUID 字符串）
    tenant_id: str  # 所属租户
    task_id: str  # 关联的 Task UUID
    action: TaskAction  # 消息语义
    payload: dict[str, Any]  # 业务字段，结构由 action 决定
    idempotency_key: str  # 幂等键，同一业务动作生成同一键
    schema_version: int = 1  # 信封格式版本
    retry_policy: RetryPolicy = RetryPolicy.RETRYABLE
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    trace_id: str | None = None  # 端到端链路追踪 ID

    @classmethod
    def for_execute(
        cls,
        *,
        tenant_id: str,
        task_id: str,
        session_id: str,
        generation: int | None = None,
        attachments: list[dict[str, Any]] | None = None,
        trace_id: str | None = None,
    ) -> TaskMessage:
        """构造执行 Task 的消息；恢复代次使用新的幂等键。

        attachments 是随任务内联传递的附件清单，每项形如
        ``{"attachment_id", "display_name", "extension", "content_b64"}``；
        附件字节只活在「消息 → Worker 内存 → 工具调用」这条路上，不落库不落盘。
        """
        payload: dict[str, Any] = {"session_id": session_id}
        idempotency_key = f"execute:{task_id}"
        if generation is not None:
            payload["execution_generation"] = generation
            idempotency_key = f"execute:{task_id}:{generation}"
        if attachments:
            payload["attachments"] = attachments
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            task_id=task_id,
            action=TaskAction.EXECUTE_TASK,
            payload=payload,
            idempotency_key=idempotency_key,
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    @classmethod
    def for_cancel(
        cls,
        *,
        tenant_id: str,
        task_id: str,
        trace_id: str | None = None,
    ) -> TaskMessage:
        """构造取消 Task 的消息。"""
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            task_id=task_id,
            action=TaskAction.CANCEL_TASK,
            payload={},
            idempotency_key=f"cancel:{task_id}",
            retry_policy=RetryPolicy.RETRYABLE,
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    @classmethod
    def for_recover(
        cls,
        *,
        tenant_id: str,
        task_id: str,
        reason: str,
        generation: int | None = None,
        trace_id: str | None = None,
    ) -> TaskMessage:
        """构造带恢复代次的恢复消息，防止旧消息重置新执行。"""
        payload: dict[str, Any] = {"reason": reason}
        idempotency_key = f"recover:{task_id}"
        if generation is not None:
            payload["recovery_generation"] = generation
            idempotency_key = f"recover:{task_id}:{generation}"
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            task_id=task_id,
            action=TaskAction.RECOVER_TASK,
            payload=payload,
            idempotency_key=idempotency_key,
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    def to_bytes(self) -> bytes:
        """序列化为 JSON bytes，用于写入 Queue 或 Outbox。"""
        body: dict[str, Any] = {
            "message_id": self.message_id,
            "tenant_id": self.tenant_id,
            "task_id": self.task_id,
            "action": self.action,
            "payload": self.payload,
            "idempotency_key": self.idempotency_key,
            "schema_version": self.schema_version,
            "retry_policy": self.retry_policy,
            "created_at": self.created_at.isoformat(),
        }
        if self.trace_id:
            body["trace_id"] = self.trace_id
        return json.dumps(body, ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> TaskMessage:
        """从 JSON bytes 反序列化；未知字段静默忽略，schema_version 不兼容时抛 ValueError。"""
        obj: dict[str, Any] = json.loads(data.decode("utf-8"))
        version = int(obj.get("schema_version", 1))
        if version > 1:
            raise ValueError(
                f"TaskMessage schema_version={version} 超出当前支持的最高版本 1，请升级消费方版本"
            )
        raw_trace_id = obj.get("trace_id")
        return cls(
            message_id=obj["message_id"],
            tenant_id=obj["tenant_id"],
            task_id=obj["task_id"],
            action=TaskAction(obj["action"]),
            payload=obj.get("payload", {}),
            idempotency_key=obj["idempotency_key"],
            schema_version=version,
            retry_policy=RetryPolicy(obj.get("retry_policy", RetryPolicy.RETRYABLE)),
            created_at=datetime.fromisoformat(obj["created_at"]),
            trace_id=str(raw_trace_id) if isinstance(raw_trace_id, str) and raw_trace_id else None,
        )


class ExecutionAction(StrEnum):
    """Execution 消息动作类型。消费方对未知类型应采用 skip 策略，不得抛硬错误。"""

    EXECUTE_EXECUTION = "execute_execution"  # 触发 Execution Worker 领取并执行
    CANCEL_EXECUTION = "cancel_execution"  # 请求取消正在执行的 Execution
    COMPLETED = "completed"  # 执行已进入可处理终态（完成/失败），通知恢复 Agent


@dataclass(frozen=True, slots=True)
class ExecutionMessage:
    """Execution 消息信封：调度执行与取消请求。

    schema_version 独立于 TaskMessage；消息只传标识，不携带工具结果
    （结果落 executions.result / result_ref，Agent 恢复时从数据库读取）。
    """

    message_id: str  # 消息唯一 ID（UUID 字符串）
    tenant_id: str  # 所属租户
    execution_id: str  # 关联的 Execution UUID
    task_id: str  # 关联的 Task UUID（取消传播与恢复定位用）
    action: ExecutionAction
    payload: dict[str, Any]  # 业务字段（attempt / reason 等）
    idempotency_key: str  # 幂等键，同一业务动作生成同一键
    schema_version: int = 1  # 信封格式版本
    retry_policy: RetryPolicy = RetryPolicy.RETRYABLE
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    trace_id: str | None = None  # 端到端链路追踪 ID

    @classmethod
    def for_execute(
        cls,
        *,
        tenant_id: str,
        execution_id: str,
        task_id: str,
        attempt: int,
        idempotency_key: str | None = None,
        trace_id: str | None = None,
    ) -> ExecutionMessage:
        """构造执行消息；幂等键带 attempt——恢复重排队不撞 Outbox 全局唯一键。

        ``idempotency_key`` 供兜底重发使用：原键已被占用时传时间桶键，
        消费侧领取是原子 CAS，重复发送安全。
        """
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            execution_id=execution_id,
            task_id=task_id,
            action=ExecutionAction.EXECUTE_EXECUTION,
            payload={"attempt": attempt},
            idempotency_key=idempotency_key or f"execution:execute:{execution_id}:{attempt}",
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    @classmethod
    def for_cancel(
        cls,
        *,
        tenant_id: str,
        execution_id: str,
        task_id: str,
        trace_id: str | None = None,
    ) -> ExecutionMessage:
        """构造取消消息；幂等键按执行 ID，重复投递天然收敛。"""
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            execution_id=execution_id,
            task_id=task_id,
            action=ExecutionAction.CANCEL_EXECUTION,
            payload={},
            idempotency_key=f"execution:cancel:{execution_id}",
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    @classmethod
    def for_completed(
        cls,
        *,
        tenant_id: str,
        execution_id: str,
        task_id: str,
        attempt: int,
        trace_id: str | None = None,
    ) -> ExecutionMessage:
        """构造完成通知消息；幂等键带 attempt——重试重投不撞 Outbox 唯一键。"""
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            execution_id=execution_id,
            task_id=task_id,
            action=ExecutionAction.COMPLETED,
            payload={"attempt": attempt},
            idempotency_key=f"execution:completed:{execution_id}:{attempt}",
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    def to_bytes(self) -> bytes:
        """序列化为 JSON bytes，用于写入 Queue 或 Outbox。"""
        body: dict[str, Any] = {
            "message_id": self.message_id,
            "tenant_id": self.tenant_id,
            "execution_id": self.execution_id,
            "task_id": self.task_id,
            "action": self.action,
            "payload": self.payload,
            "idempotency_key": self.idempotency_key,
            "schema_version": self.schema_version,
            "retry_policy": self.retry_policy,
            "created_at": self.created_at.isoformat(),
        }
        if self.trace_id:
            body["trace_id"] = self.trace_id
        return json.dumps(body, ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> ExecutionMessage:
        """从 JSON bytes 反序列化；未知字段静默忽略，schema_version 不兼容时抛 ValueError。"""
        obj: dict[str, Any] = json.loads(data.decode("utf-8"))
        version = int(obj.get("schema_version", 1))
        if version > 1:
            raise ValueError(
                f"ExecutionMessage schema_version={version} 超出支持的最高版本 1，请升级消费方版本"
            )
        raw_trace_id = obj.get("trace_id")
        return cls(
            message_id=obj["message_id"],
            tenant_id=obj["tenant_id"],
            execution_id=obj["execution_id"],
            task_id=obj["task_id"],
            action=ExecutionAction(obj["action"]),
            payload=obj.get("payload", {}),
            idempotency_key=obj["idempotency_key"],
            schema_version=version,
            retry_policy=RetryPolicy(obj.get("retry_policy", RetryPolicy.RETRYABLE)),
            created_at=datetime.fromisoformat(obj["created_at"]),
            trace_id=str(raw_trace_id) if isinstance(raw_trace_id, str) and raw_trace_id else None,
        )
