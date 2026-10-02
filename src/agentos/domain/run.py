"""AgentRun 与 AgentStep 领域实体及相关枚举，不包含任何框架依赖。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal


class RunStatus(StrEnum):
    """Agent 运行的生命周期状态。"""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class StepStatus(StrEnum):
    """单步执行的生命周期状态。"""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


_TERMINAL_RUN_STATUSES: frozenset[RunStatus] = frozenset(
    {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}
)

_TERMINAL_STEP_STATUSES: frozenset[StepStatus] = frozenset(
    {StepStatus.COMPLETED, StepStatus.FAILED, StepStatus.SKIPPED}
)


@dataclass(frozen=True, slots=True)
class AgentRun:
    """一次完整的 Agent 运行，是聚合根。

    不变量：
    - tenant_id 与 agent_id 在整个生命周期内不变。
    - 进入终态（completed / failed / cancelled）后不再迁移。
    - finished_at 仅在进入终态时设置。
    """

    id: uuid.UUID
    tenant_id: str
    agent_id: str
    status: RunStatus
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        agent_id: str,
        metadata: dict[str, Any] | None = None,
    ) -> AgentRun:
        """工厂方法：创建 PENDING 状态的新运行。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            agent_id=agent_id,
            status=RunStatus.PENDING,
            created_at=now,
            updated_at=now,
            finished_at=None,
            metadata=metadata or {},
        )

    def with_status(
        self,
        status: RunStatus,
        *,
        finished_at: datetime | None = None,
    ) -> AgentRun:
        """返回更新了状态的新不可变实体；进入终态时自动记录 finished_at。"""
        effective_finished = (
            finished_at or datetime.now(UTC)
            if status in _TERMINAL_RUN_STATUSES
            else self.finished_at
        )
        return AgentRun(
            id=self.id,
            tenant_id=self.tenant_id,
            agent_id=self.agent_id,
            status=status,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
            finished_at=effective_finished,
            metadata=self.metadata,
        )

    @property
    def is_terminal(self) -> bool:
        """当前状态是否为终态。"""
        return self.status in _TERMINAL_RUN_STATUSES


@dataclass(frozen=True, slots=True)
class AgentStep:
    """AgentRun 中的单个执行步骤。

    不变量：
    - run_id 与 tenant_id 在整个生命周期内不变。
    - step_index 在同一 run 内唯一且从 0 开始递增。

    状态迁移：
        PENDING  → RUNNING   : start()
        RUNNING  → COMPLETED : finish(COMPLETED, output_data=...)
        RUNNING  → FAILED    : finish(FAILED, error_message=...)
        PENDING  → SKIPPED   : finish(SKIPPED)

    进入终态后不再迁移；finish() 在终态调用时抛出 StepAlreadyTerminalError。
    """

    id: uuid.UUID
    run_id: uuid.UUID
    tenant_id: str
    step_index: int
    status: StepStatus
    created_at: datetime
    finished_at: datetime | None = None
    input_data: str | None = None
    output_data: str | None = None
    error_message: str | None = None

    @classmethod
    def create(
        cls,
        *,
        run_id: uuid.UUID,
        tenant_id: str,
        step_index: int,
        input_data: str | None = None,
    ) -> AgentStep:
        """工厂方法：创建 PENDING 状态的新步骤。"""
        return cls(
            id=uuid.uuid4(),
            run_id=run_id,
            tenant_id=tenant_id,
            step_index=step_index,
            status=StepStatus.PENDING,
            created_at=datetime.now(UTC),
            finished_at=None,
            input_data=input_data,
            output_data=None,
            error_message=None,
        )

    def start(self) -> AgentStep:
        """将步骤从 PENDING 迁移到 RUNNING，返回新不可变实体。

        若当前状态不是 PENDING，抛出 StepTransitionError。
        """
        if self.status != StepStatus.PENDING:
            raise StepTransitionError(
                f"步骤 {self.id} 当前状态为 {self.status}，无法迁移到 RUNNING"
            )
        return AgentStep(
            id=self.id,
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            step_index=self.step_index,
            status=StepStatus.RUNNING,
            created_at=self.created_at,
            finished_at=None,
            input_data=self.input_data,
            output_data=None,
            error_message=None,
        )

    def finish(
        self,
        status: Literal[StepStatus.COMPLETED, StepStatus.FAILED, StepStatus.SKIPPED],
        *,
        output_data: str | None = None,
        error_message: str | None = None,
    ) -> AgentStep:
        """将步骤迁移到终态，返回新不可变实体。

        - COMPLETED：应提供 output_data（可为空字符串）。
        - FAILED：应提供 error_message 便于排查。
        - SKIPPED：output_data 和 error_message 均可省略。
        若当前已是终态，抛出 StepAlreadyTerminalError。
        """
        if self.is_terminal:
            raise StepAlreadyTerminalError(
                f"步骤 {self.id} 已处于终态 {self.status}，不可再次迁移"
            )
        return AgentStep(
            id=self.id,
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            step_index=self.step_index,
            status=status,
            created_at=self.created_at,
            finished_at=datetime.now(UTC),
            input_data=self.input_data,
            output_data=output_data,
            error_message=error_message,
        )

    @property
    def is_terminal(self) -> bool:
        """当前状态是否为终态。"""
        return self.status in _TERMINAL_STEP_STATUSES


class StepTransitionError(Exception):
    """步骤状态迁移不合法时抛出（如从非 PENDING 状态调用 start()）。"""


class StepAlreadyTerminalError(Exception):
    """步骤已处于终态，再次调用 finish() 时抛出。"""
