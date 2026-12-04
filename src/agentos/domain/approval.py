"""Approval 领域实体：需要人工介入确认的审批请求。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - id、tenant_id、task_id、step_id 在整个生命周期内不变。
  - 进入终态（APPROVED / REJECTED / EXPIRED）后不再迁移。
  - 审批结果（决策人、理由、时间）在决策后不可修改。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class ApprovalStatus(StrEnum):
    """审批请求状态。

    状态迁移：
        PENDING → APPROVED : 人工批准
        PENDING → REJECTED : 人工拒绝
        PENDING → EXPIRED  : 超过截止时间未处理（系统驱动）
    """

    PENDING = "pending"  # 等待人工决策
    APPROVED = "approved"  # 已批准，终态
    REJECTED = "rejected"  # 已拒绝，终态
    EXPIRED = "expired"  # 已过期，终态


_TERMINAL_APPROVAL_STATUSES: frozenset[ApprovalStatus] = frozenset(
    {ApprovalStatus.APPROVED, ApprovalStatus.REJECTED, ApprovalStatus.EXPIRED}
)


@dataclass(frozen=True, slots=True)
class Approval:
    """一次人工介入审批请求。

    由 AgentLoop 在需要高风险操作确认时创建；
    Task 在等待审批期间迁移为 WAITING 状态。
    """

    id: uuid.UUID
    tenant_id: str
    task_id: uuid.UUID
    run_id: uuid.UUID
    step_id: uuid.UUID | None  # 关联的 Step；无对应 Step 时为 None
    prompt: str  # 提交给人工审批者的提示内容（不含 Secret）
    status: ApprovalStatus
    expires_at: datetime  # 超过此时间未处理则自动 EXPIRED
    decided_by: str | None  # 决策人 user_id；PENDING 时为 None
    decision_reason: str | None  # 决策理由；可为空字符串
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    # 触发审批的工具调用 ID（模型生成的 call id，非 UUID 所以独立 TEXT 列）。
    # 挂起状态的唯一权威关联：批准/拒绝后 Loop 靠 (task_id, tool_call_id)
    # 找到审批结论，决定继续执行还是把该调用标记为被拒。
    tool_call_id: str | None = None

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_id: uuid.UUID | None,
        prompt: str,
        expires_at: datetime,
        metadata: dict[str, Any] | None = None,
        tool_call_id: str | None = None,
    ) -> Approval:
        """工厂方法：创建 PENDING 状态的审批请求。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
            prompt=prompt,
            status=ApprovalStatus.PENDING,
            expires_at=expires_at,
            decided_by=None,
            decision_reason=None,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
            tool_call_id=tool_call_id,
        )

    def approve(self, *, decided_by: str, reason: str = "") -> Approval:
        """将审批迁移为 APPROVED；已是终态时抛出 ApprovalAlreadyTerminalError。"""
        self._assert_not_terminal()
        return self._with_decision(ApprovalStatus.APPROVED, decided_by=decided_by, reason=reason)

    def reject(self, *, decided_by: str, reason: str = "") -> Approval:
        """将审批迁移为 REJECTED；已是终态时抛出 ApprovalAlreadyTerminalError。"""
        self._assert_not_terminal()
        return self._with_decision(ApprovalStatus.REJECTED, decided_by=decided_by, reason=reason)

    def expire(self) -> Approval:
        """将审批迁移为 EXPIRED（系统驱动）；已是终态时抛出 ApprovalAlreadyTerminalError。"""
        self._assert_not_terminal()
        return self._with_decision(
            ApprovalStatus.EXPIRED, decided_by=None, reason="超过截止时间未处理"
        )

    def _with_decision(
        self,
        status: ApprovalStatus,
        *,
        decided_by: str | None,
        reason: str,
    ) -> Approval:
        return Approval(
            id=self.id,
            tenant_id=self.tenant_id,
            task_id=self.task_id,
            run_id=self.run_id,
            step_id=self.step_id,
            prompt=self.prompt,
            status=status,
            expires_at=self.expires_at,
            decided_by=decided_by,
            decision_reason=reason,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
            tool_call_id=self.tool_call_id,
        )

    def _assert_not_terminal(self) -> None:
        if self.is_terminal:
            raise ApprovalAlreadyTerminalError(
                f"Approval {self.id} 已处于终态 {self.status}，不可再次决策"
            )

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态。"""
        return self.status in _TERMINAL_APPROVAL_STATUSES

    @property
    def is_expired(self) -> bool:
        """是否已过期（按服务器时间判断）。"""
        return datetime.now(UTC) > self.expires_at and self.status == ApprovalStatus.PENDING


class ApprovalAlreadyTerminalError(Exception):
    """Approval 已处于终态，再次决策时抛出。"""
