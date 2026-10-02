"""Operation 幂等账本实体：追踪每次外部副作用的意图与结果。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - operation_id 是调用方提供的幂等键，在整个生命周期内不变。
  - 意图（intent）在 PENDING 时写入，之后不可修改。
  - 进入终态（SUCCESS / FAILED / UNKNOWN）后不再流转。
  - UNKNOWN 表示副作用已发出但结果不确定，调用方禁止重试，须人工或异步核查。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class OperationStatus(StrEnum):
    """Operation 生命周期状态。

    状态迁移：
        PENDING → SUCCESS : 外部副作用确认成功
        PENDING → FAILED  : 外部副作用确认失败（可安全重试）
        PENDING → UNKNOWN : 外部副作用已发出但结果不确定（禁止重试）
    """

    PENDING = "pending"   # 意图已记录，副作用尚未发出或结果未知
    SUCCESS = "success"   # 副作用已确认成功，终态
    FAILED = "failed"     # 副作用已确认失败（可以用新 operation_id 重试），终态
    UNKNOWN = "unknown"   # 副作用已发出但结果不确定，禁止重试，须人工核查，终态


_TERMINAL_OPERATION_STATUSES: frozenset[OperationStatus] = frozenset(
    {OperationStatus.SUCCESS, OperationStatus.FAILED, OperationStatus.UNKNOWN}
)


@dataclass(frozen=True, slots=True)
class Operation:
    """单次外部副作用操作的幂等账本记录。

    调用方在发出任何外部副作用（工具调用、第三方 API 写操作）前必须先写入 PENDING，
    副作用完成（成功或失败）后更新为对应终态。
    若进程在发出副作用后崩溃，status 保持 UNKNOWN，后续由 Recovery 机制核查。
    """

    operation_id: str           # 幂等键，由调用方生成（UUID 字符串）
    tenant_id: str
    category: str               # 操作类别，如 "tool_call.video.generate"
    intent: str                 # 人类可读的意图描述，禁止包含 Secret
    status: OperationStatus
    result_summary: str | None  # 结果摘要（成功 / 失败原因）；PENDING 时为 None
    metadata: dict[str, Any]    # 扩展字段（工具名、参数摘要等），禁止包含 Secret
    created_at: datetime
    resolved_at: datetime | None

    @classmethod
    def create(
        cls,
        *,
        operation_id: str,
        tenant_id: str,
        category: str,
        intent: str,
        metadata: dict[str, Any] | None = None,
    ) -> Operation:
        """工厂方法：记录副作用意图，初始状态为 PENDING。"""
        if not operation_id.strip():
            raise ValueError("operation_id 不能为空")
        if not tenant_id.strip():
            raise ValueError("tenant_id 不能为空")
        return cls(
            operation_id=operation_id,
            tenant_id=tenant_id,
            category=category,
            intent=intent,
            status=OperationStatus.PENDING,
            result_summary=None,
            metadata=metadata or {},
            created_at=datetime.now(UTC),
            resolved_at=None,
        )

    def resolve(
        self,
        status: OperationStatus,
        *,
        result_summary: str = "",
    ) -> Operation:
        """将操作迁移到终态，返回新不可变实体。

        已是终态时抛出 OperationAlreadyResolvedError。
        status 必须是终态值（SUCCESS / FAILED / UNKNOWN）。
        """
        if self.is_terminal:
            raise OperationAlreadyResolvedError(
                f"Operation {self.operation_id} 已处于终态 {self.status}，不可再次流转"
            )
        if status == OperationStatus.PENDING:
            raise ValueError("resolve() 的目标状态不能是 PENDING")
        return Operation(
            operation_id=self.operation_id,
            tenant_id=self.tenant_id,
            category=self.category,
            intent=self.intent,
            status=status,
            result_summary=result_summary or None,
            metadata=self.metadata,
            created_at=self.created_at,
            resolved_at=datetime.now(UTC),
        )

    def mark_success(self, *, result_summary: str = "") -> Operation:
        """便捷方法：迁移到 SUCCESS。"""
        return self.resolve(OperationStatus.SUCCESS, result_summary=result_summary)

    def mark_failed(self, *, result_summary: str = "") -> Operation:
        """便捷方法：迁移到 FAILED（副作用未发生，可用新 operation_id 重试）。"""
        return self.resolve(OperationStatus.FAILED, result_summary=result_summary)

    def mark_unknown(self, *, result_summary: str = "") -> Operation:
        """便捷方法：迁移到 UNKNOWN（副作用已发出但结果不确定，禁止重试）。"""
        return self.resolve(OperationStatus.UNKNOWN, result_summary=result_summary)

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态。"""
        return self.status in _TERMINAL_OPERATION_STATUSES

    @property
    def is_retryable(self) -> bool:
        """是否允许以新 operation_id 重试。只有 FAILED 终态可重试。"""
        return self.status == OperationStatus.FAILED


class OperationAlreadyResolvedError(Exception):
    """Operation 已处于终态，再次流转时抛出。"""
