"""Session 领域实体：Agent 的长期持久工作空间。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - id、tenant_id、config、user_id 在整个生命周期内不变。
  - 进入 ARCHIVED 终态后不再迁移。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class SessionStatus(StrEnum):
    """Session 生命周期状态。

    状态迁移：
        IDLE      → RUNNING   : 收到新消息/恢复执行
        RUNNING   → WAITING   : Task 需要等待用户确认或外部输入
        RUNNING   → IDLE      : Task 正常完成
        RUNNING   → PAUSED    : 用户主动暂停
        WAITING   → RUNNING   : 外部输入到达
        PAUSED    → IDLE      : 用户恢复
        *         → ARCHIVED  : 归档终态，不可恢复
    """

    IDLE = "idle"  # 空闲，等待新任务
    RUNNING = "running"  # 正在执行任务
    WAITING = "waiting"  # 等待用户确认或外部输入
    PAUSED = "paused"  # 用户主动暂停
    ARCHIVED = "archived"  # 归档终态


_TERMINAL_SESSION_STATUSES: frozenset[SessionStatus] = frozenset({SessionStatus.ARCHIVED})


@dataclass(frozen=True, slots=True)
class SessionViewerScope:
    """查询会话时的数据可见范围。

    可见性按会话所属账号的当前部门判定：本人创建的一律可见，其余要求所属部门
    落在 {@code dept_ids} 内。调岗后历史会话的可见性会随账号当前部门变化——
    这里不做创建时快照，是因为会话数据目前没有独立的部门归属列，先以最小改动
    堵住「同租户任意账号可列出全员会话」的越权。
    """

    user_id: str
    unrestricted: bool
    dept_ids: tuple[str, ...] = ()

    @classmethod
    def owner_only(cls, user_id: str) -> SessionViewerScope:
        """没有授权副本时的兜底：只能看自己创建的会话。"""
        return cls(user_id=user_id, unrestricted=False)


@dataclass(frozen=True, slots=True)
class Session:
    """Agent 的长期持久工作空间。

    即使客户端断开连接，Session 仍然存在并可恢复。
    Session 保存一次通用 Agent 执行所需的完整配置，保证会话行为稳定。
    一个 Session 可以包含多个 Task（顺序或并发执行）。
    """

    id: uuid.UUID
    tenant_id: str
    config: dict[str, Any]
    user_id: str  # 创建此 Session 的用户标识
    title: str  # 会话标题，可由用户或 Agent 设置
    status: SessionStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        config: dict[str, Any],
        user_id: str,
        title: str = "",
        metadata: dict[str, Any] | None = None,
    ) -> Session:
        """工厂方法：创建 IDLE 状态的新 Session。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            config=config,
            user_id=user_id,
            title=title,
            status=SessionStatus.IDLE,
            metadata=metadata or {},
            created_at=now,
            updated_at=now,
        )

    def with_status(self, status: SessionStatus) -> Session:
        """返回更新了状态的新不可变实体。

        进入 ARCHIVED 终态后再次调用时抛出 SessionAlreadyArchivedError。
        """
        if self.is_terminal:
            raise SessionAlreadyArchivedError(
                f"Session {self.id} 已处于 ARCHIVED 终态，不可再次迁移"
            )
        return Session(
            id=self.id,
            tenant_id=self.tenant_id,
            config=self.config,
            user_id=self.user_id,
            title=self.title,
            status=status,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def with_title(self, title: str) -> Session:
        """返回更新了标题的新不可变实体。"""
        return Session(
            id=self.id,
            tenant_id=self.tenant_id,
            config=self.config,
            user_id=self.user_id,
            title=title,
            status=self.status,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    def with_config(self, config: dict[str, Any]) -> Session:
        """返回替换了运行配置的新不可变实体。

        仅允许 IDLE 状态更新：RUNNING/WAITING 期间任务正按旧配置执行，
        中途换配置会造成同一会话内行为不一致。
        """
        if self.status != SessionStatus.IDLE:
            raise SessionConfigLockedError(
                f"Session {self.id} 状态为 {self.status.value}，只有 IDLE 状态才允许更新配置"
            )
        return Session(
            id=self.id,
            tenant_id=self.tenant_id,
            config=config,
            user_id=self.user_id,
            title=self.title,
            status=self.status,
            metadata=self.metadata,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态（ARCHIVED）。"""
        return self.status in _TERMINAL_SESSION_STATUSES

    @property
    def can_accept_task(self) -> bool:
        """当前状态是否可以接受新 Task。"""
        return self.status == SessionStatus.IDLE


class SessionAlreadyArchivedError(Exception):
    """Session 已处于 ARCHIVED 终态，再次流转时抛出。"""


class SessionConfigLockedError(Exception):
    """Session 非 IDLE 状态时尝试更新配置抛出。"""
