"""集中式状态机转换表：覆盖 Run、Step、Approval、Operation、Task、Session、Agent 全部聚合根。

规则：
- 本文件只依赖 stdlib 和同包内的纯领域枚举，禁止引入框架或基础设施依赖。
- 所有合法转换在此声明；实体方法调用 assert_transition() 做统一校验。
- 非法转换一律 fail closed（抛出 InvalidTransitionError），不做静默降级。
- 新增状态或转换时必须同步更新对应的 TRANSITIONS 字典，并更新文档矩阵。

使用方式：
    from agentos.domain.state_machines import assert_transition, RunStatus
    assert_transition(RunStatus, current=RunStatus.PENDING, target=RunStatus.RUNNING)
"""

from __future__ import annotations

from typing import TypeVar

from agentos.domain.agent import AgentStatus
from agentos.domain.approval import ApprovalStatus
from agentos.domain.artifact import ArtifactStatus
from agentos.domain.operation import OperationStatus
from agentos.domain.run import RunStatus, StepStatus
from agentos.domain.session import SessionStatus
from agentos.domain.task import TaskStatus
from agentos.domain.tenant import TenantStatus

_Status = TypeVar("_Status")


class InvalidTransitionError(Exception):
    """非法状态迁移时抛出。携带聚合类型名、当前状态和目标状态。"""

    def __init__(self, aggregate: str, current: object, target: object) -> None:
        super().__init__(f"{aggregate} 不允许从 {current!r} 迁移到 {target!r}")
        self.aggregate = aggregate
        self.current = current
        self.target = target


# ── AgentRun ──
# PENDING  → RUNNING / CANCELLED
# RUNNING  → COMPLETED / FAILED / CANCELLED
# FAILED   → RUNNING  （Recovery 重新执行）
_RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.PENDING: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.RUNNING: frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}),
    RunStatus.FAILED:  frozenset({RunStatus.RUNNING}),
    RunStatus.COMPLETED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
}

# ── AgentStep ──
# PENDING  → RUNNING / SKIPPED
# RUNNING  → COMPLETED / FAILED
_STEP_TRANSITIONS: dict[StepStatus, frozenset[StepStatus]] = {
    StepStatus.PENDING:   frozenset({StepStatus.RUNNING, StepStatus.SKIPPED}),
    StepStatus.RUNNING:   frozenset({StepStatus.COMPLETED, StepStatus.FAILED}),
    StepStatus.COMPLETED: frozenset(),
    StepStatus.FAILED:    frozenset(),
    StepStatus.SKIPPED:   frozenset(),
}

# ── Task ──
# PENDING  → RUNNING / CANCELLED
# RUNNING  → WAITING / PAUSED / COMPLETED / FAILED / CANCELLED
# WAITING  → RUNNING / CANCELLED
# PAUSED   → RUNNING / CANCELLED
# FAILED   → CANCELLED  （系统归档，非重试）
_TASK_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.PENDING:   frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.RUNNING:   frozenset({TaskStatus.WAITING, TaskStatus.PAUSED,
                                     TaskStatus.COMPLETED, TaskStatus.FAILED,
                                     TaskStatus.CANCELLED}),
    TaskStatus.WAITING:   frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.PAUSED:    frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.COMPLETED: frozenset(),
    TaskStatus.FAILED:    frozenset({TaskStatus.CANCELLED}),
    TaskStatus.CANCELLED: frozenset(),
}

# ── Session ──
# IDLE      → RUNNING / ARCHIVED
# RUNNING   → IDLE / WAITING / PAUSED / ARCHIVED
# WAITING   → RUNNING / IDLE / ARCHIVED
# PAUSED    → IDLE / RUNNING / ARCHIVED
_SESSION_TRANSITIONS: dict[SessionStatus, frozenset[SessionStatus]] = {
    SessionStatus.IDLE:     frozenset({SessionStatus.RUNNING, SessionStatus.ARCHIVED}),
    SessionStatus.RUNNING:  frozenset({SessionStatus.IDLE, SessionStatus.WAITING,
                                       SessionStatus.PAUSED, SessionStatus.ARCHIVED}),
    SessionStatus.WAITING:  frozenset({SessionStatus.RUNNING, SessionStatus.IDLE,
                                       SessionStatus.ARCHIVED}),
    SessionStatus.PAUSED:   frozenset({SessionStatus.IDLE, SessionStatus.RUNNING,
                                       SessionStatus.ARCHIVED}),
    SessionStatus.ARCHIVED: frozenset(),
}

# ── Approval ──
# PENDING → APPROVED / REJECTED / EXPIRED
_APPROVAL_TRANSITIONS: dict[ApprovalStatus, frozenset[ApprovalStatus]] = {
    ApprovalStatus.PENDING:  frozenset({ApprovalStatus.APPROVED,
                                        ApprovalStatus.REJECTED,
                                        ApprovalStatus.EXPIRED}),
    ApprovalStatus.APPROVED: frozenset(),
    ApprovalStatus.REJECTED: frozenset(),
    ApprovalStatus.EXPIRED:  frozenset(),
}

# ── Operation ──
# PENDING → SUCCESS / FAILED / UNKNOWN
_OPERATION_TRANSITIONS: dict[OperationStatus, frozenset[OperationStatus]] = {
    OperationStatus.PENDING: frozenset({OperationStatus.SUCCESS,
                                        OperationStatus.FAILED,
                                        OperationStatus.UNKNOWN}),
    OperationStatus.SUCCESS: frozenset(),
    OperationStatus.FAILED:  frozenset(),
    OperationStatus.UNKNOWN: frozenset(),
}

# ── Agent ──
# DRAFT  → ACTIVE / ARCHIVED
# ACTIVE → ARCHIVED
_AGENT_TRANSITIONS: dict[AgentStatus, frozenset[AgentStatus]] = {
    AgentStatus.DRAFT:    frozenset({AgentStatus.ACTIVE, AgentStatus.ARCHIVED}),
    AgentStatus.ACTIVE:   frozenset({AgentStatus.ARCHIVED}),
    AgentStatus.ARCHIVED: frozenset(),
}

# ── Artifact ──
# PENDING → READY / FAILED
# READY   → DELETED
_ARTIFACT_TRANSITIONS: dict[ArtifactStatus, frozenset[ArtifactStatus]] = {
    ArtifactStatus.PENDING: frozenset({ArtifactStatus.READY, ArtifactStatus.FAILED}),
    ArtifactStatus.READY:   frozenset({ArtifactStatus.DELETED}),
    ArtifactStatus.FAILED:  frozenset(),
    ArtifactStatus.DELETED: frozenset(),
}

# ── Tenant ──
# ACTIVE    → SUSPENDED / DELETED
# SUSPENDED → ACTIVE / DELETED
_TENANT_TRANSITIONS: dict[TenantStatus, frozenset[TenantStatus]] = {
    TenantStatus.ACTIVE:    frozenset({TenantStatus.SUSPENDED, TenantStatus.DELETED}),
    TenantStatus.SUSPENDED: frozenset({TenantStatus.ACTIVE, TenantStatus.DELETED}),
    TenantStatus.DELETED:   frozenset(),
}

# 聚合根类型 → (名称, 转换表)
_REGISTRY: dict[type, tuple[str, dict]] = {
    RunStatus:      ("AgentRun",  _RUN_TRANSITIONS),
    StepStatus:     ("AgentStep", _STEP_TRANSITIONS),
    TaskStatus:     ("Task",      _TASK_TRANSITIONS),
    SessionStatus:  ("Session",   _SESSION_TRANSITIONS),
    ApprovalStatus: ("Approval",  _APPROVAL_TRANSITIONS),
    OperationStatus:("Operation", _OPERATION_TRANSITIONS),
    AgentStatus:    ("Agent",     _AGENT_TRANSITIONS),
    ArtifactStatus: ("Artifact",  _ARTIFACT_TRANSITIONS),
    TenantStatus:   ("Tenant",    _TENANT_TRANSITIONS),
}


def assert_transition(status_type: type, *, current: object, target: object) -> None:
    """断言从 current 到 target 的迁移合法；非法时抛出 InvalidTransitionError。

    用法：
        assert_transition(RunStatus, current=run.status, target=RunStatus.RUNNING)
    """
    entry = _REGISTRY.get(status_type)
    if entry is None:
        raise ValueError(f"未在状态机注册表中找到状态类型：{status_type!r}")
    aggregate_name, transitions = entry
    allowed: frozenset = transitions.get(current, frozenset())  # type: ignore[assignment]
    if target not in allowed:
        raise InvalidTransitionError(aggregate_name, current, target)


def allowed_transitions(status_type: type, current: object) -> frozenset:
    """返回从 current 状态出发的所有合法目标状态集合。"""
    entry = _REGISTRY.get(status_type)
    if entry is None:
        raise ValueError(f"未在状态机注册表中找到状态类型：{status_type!r}")
    _, transitions = entry
    return transitions.get(current, frozenset())  # type: ignore[return-value]


def is_terminal(status_type: type, status: object) -> bool:
    """判断给定状态是否为该聚合根的终态（无合法出边）。"""
    return len(allowed_transitions(status_type, status)) == 0
