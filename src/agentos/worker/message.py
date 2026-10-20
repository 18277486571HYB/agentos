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

    @classmethod
    def for_execute(
        cls,
        *,
        tenant_id: str,
        task_id: str,
        session_id: str,
        generation: int | None = None,
        attachments: list[dict[str, Any]] | None = None,
        principal_scopes: list[str] | None = None,
    ) -> TaskMessage:
        """构造执行 Task 的消息；恢复代次使用新的幂等键。

        attachments 是随任务内联传递的附件清单，每项形如
        ``{"attachment_id", "display_name", "extension", "content_b64"}``；
        附件字节只活在「消息 → Worker 内存 → 工具调用」这条路上，不落库不落盘。

        principal_scopes 是提交者令牌的权限集合，供 Worker 执行插件工具时
        校验插件声明的 required_scopes。缺省（None）表示不校验，仅在内部
        重投（恢复）等无凭据来源的场景出现。
        """
        payload: dict[str, Any] = {"session_id": session_id}
        idempotency_key = f"execute:{task_id}"
        if generation is not None:
            payload["execution_generation"] = generation
            idempotency_key = f"execute:{task_id}:{generation}"
        if attachments:
            payload["attachments"] = attachments
        if principal_scopes is not None:
            payload["principal_scopes"] = sorted(principal_scopes)
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            task_id=task_id,
            action=TaskAction.EXECUTE_TASK,
            payload=payload,
            idempotency_key=idempotency_key,
        )

    @classmethod
    def for_cancel(cls, *, tenant_id: str, task_id: str) -> TaskMessage:
        """构造取消 Task 的消息。"""
        return cls(
            message_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            task_id=task_id,
            action=TaskAction.CANCEL_TASK,
            payload={},
            idempotency_key=f"cancel:{task_id}",
            retry_policy=RetryPolicy.RETRYABLE,
        )

    @classmethod
    def for_recover(
        cls,
        *,
        tenant_id: str,
        task_id: str,
        reason: str,
        generation: int | None = None,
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
        )

    def to_bytes(self) -> bytes:
        """序列化为 JSON bytes，用于写入 Queue 或 Outbox。"""
        return json.dumps(
            {
                "message_id": self.message_id,
                "tenant_id": self.tenant_id,
                "task_id": self.task_id,
                "action": self.action,
                "payload": self.payload,
                "idempotency_key": self.idempotency_key,
                "schema_version": self.schema_version,
                "retry_policy": self.retry_policy,
                "created_at": self.created_at.isoformat(),
            },
            ensure_ascii=False,
        ).encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> TaskMessage:
        """从 JSON bytes 反序列化；未知字段静默忽略，schema_version 不兼容时抛 ValueError。"""
        obj: dict[str, Any] = json.loads(data.decode("utf-8"))
        version = int(obj.get("schema_version", 1))
        if version > 1:
            raise ValueError(
                f"TaskMessage schema_version={version} 超出当前支持的最高版本 1，请升级消费方版本"
            )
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
        )
