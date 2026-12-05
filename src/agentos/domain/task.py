"""Task 领域实体：Session 内单次具体的 Agent 执行任务。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - id、tenant_id、session_id 在整个生命周期内不变。
  - 进入终态（COMPLETED / FAILED / CANCELLED）后不再迁移。
  - Task 的生命周期与 HTTP 请求完全分离，浏览器关闭不等于 Task 停止。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class TaskStatus(StrEnum):
    """Task 生命周期状态。

    状态迁移：
        PENDING           → RUNNING / CANCELLED
        RUNNING           → WAITING / WAITING_EXECUTION / PAUSED /
                            COMPLETED / FAILED / CANCELLED
        WAITING           → RUNNING / CANCELLED（审批恢复）
        WAITING_EXECUTION → RUNNING / CANCELLED / FAILED（Execution 完成/失败恢复）
        PAUSED            → RUNNING / CANCELLED
        COMPLETED / FAILED / CANCELLED : 终态
    """

    PENDING = "pending"  # 等待 Worker 拾取
    RUNNING = "running"  # 正在执行
    WAITING = "waiting"  # 等待人工确认或外部输入（审批）
    WAITING_EXECUTION = "waiting_execution"  # 长工具已提交 Execution，等待独立执行完成
    PAUSED = "paused"  # 用户主动暂停
    COMPLETED = "completed"  # 正常完成，终态
    FAILED = "failed"  # 不可恢复失败，终态
    CANCELLED = "cancelled"  # 取消，终态


_TERMINAL_TASK_STATUSES: frozenset[TaskStatus] = frozenset(
    {TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED}
)

# 允许取消的非终态状态（COMPLETED 不可取消）
_CANCELLABLE_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.PENDING,
        TaskStatus.RUNNING,
        TaskStatus.WAITING,
        TaskStatus.WAITING_EXECUTION,
        TaskStatus.PAUSED,
    }
)


@dataclass(frozen=True, slots=True)
class Task:
    """Session 内单次具体的 Agent 执行任务。

    一个 Session 可包含多个 Task，Task 与 HTTP 请求生命周期完全分离。
    Task 持有 lease_id，用于 Worker 的排他性执行和 Fencing 保护。
    """

    id: uuid.UUID
    tenant_id: str
    session_id: uuid.UUID
    agent_run_id: uuid.UUID | None  # 关联的底层 AgentRun，执行时赋值
    status: TaskStatus
    input_message: str  # 用户输入或触发内容
    output_message: str | None  # 最终输出（完成后赋值）
    error_message: str | None  # 失败原因（失败后赋值）
    lease_id: str | None  # Worker Lease 标识，用于 Fencing
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        input_message: str,
        metadata: dict[str, Any] | None = None,
    ) -> Task:
        """工厂方法：创建 PENDING 状态的新 Task。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            session_id=session_id,
            agent_run_id=None,
            status=TaskStatus.PENDING,
            input_message=input_message,
            output_message=None,
            error_message=None,
            lease_id=None,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
            finished_at=None,
        )

    def with_status(
        self,
        status: TaskStatus,
        *,
        output_message: str | None = None,
        error_message: str | None = None,
        lease_id: str | None = None,
        agent_run_id: uuid.UUID | None = None,
    ) -> Task:
        """返回更新了状态的新不可变实体。

        进入终态后再次调用时抛出 TaskAlreadyTerminalError。
        取消已完成的 Task 时抛出 TaskAlreadyTerminalError。
        """
        if self.is_terminal:
            raise TaskAlreadyTerminalError(f"Task {self.id} 已处于终态 {self.status}，不可再次迁移")
        now = datetime.now(UTC)
        finished = now if status in _TERMINAL_TASK_STATUSES else self.finished_at
        return Task(
            id=self.id,
            tenant_id=self.tenant_id,
            session_id=self.session_id,
            agent_run_id=agent_run_id if agent_run_id is not None else self.agent_run_id,
            status=status,
            input_message=self.input_message,
            output_message=output_message if output_message is not None else self.output_message,
            error_message=error_message if error_message is not None else self.error_message,
            lease_id=lease_id if lease_id is not None else self.lease_id,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=now,
            finished_at=finished,
        )

    @property
    def is_terminal(self) -> bool:
        """当前状态是否为终态。"""
        return self.status in _TERMINAL_TASK_STATUSES

    @property
    def is_cancellable(self) -> bool:
        """当前状态是否允许取消。"""
        return self.status in _CANCELLABLE_STATUSES


class TaskAlreadyTerminalError(Exception):
    """Task 已处于终态，再次流转时抛出。"""

    def __init__(self, message: str) -> None:
        super().__init__(message)


@dataclass(frozen=True, slots=True)
class RecoveryClaim:
    """RecoveryScanner 原子领取的一次过期 Task 恢复代次。"""

    task_id: uuid.UUID
    tenant_id: str
    session_id: uuid.UUID
    generation: int
