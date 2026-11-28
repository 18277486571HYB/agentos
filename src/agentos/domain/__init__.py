"""domain 包：领域实体、值对象、状态机、事件、错误与端口。

对外暴露所有核心类型，基础设施层和应用层通过此包导入，不直接访问子模块。
"""

from agentos.domain.approval import Approval, ApprovalAlreadyTerminalError, ApprovalStatus
from agentos.domain.artifact import (
    Artifact,
    ArtifactAlreadyTerminalError,
    ArtifactStatus,
    ArtifactType,
)
from agentos.domain.errors import (
    AgentOSError,
    AlreadyTerminalError,
    ConflictError,
    DeadlineExceededError,
    ErrorCode,
    ExternalDependencyError,
    InternalError,
    InvalidArgumentError,
    MissingRequiredFieldError,
    NotFoundError,
    OptimisticLockError,
    PolicyViolationError,
    QuotaExceededError,
    ToolTimeoutError,
    UnknownSideEffectError,
)
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import (
    LoopConfig,
    MessageRole,
    ModelMessage,
    ModelResponse,
    ToolCall,
    ToolResult,
)
from agentos.domain.ports import (
    AgentEventStore,
    AgentEventStoreReader,
    AgentEventStoreWriter,
    ApprovalRepository,
    ArtifactRepository,
    Clock,
    EventStore,
    IdGenerator,
    ModelGateway,
    OutboxPort,
    RunRepository,
    SessionRepository,
    TaskRepository,
    TenantRepository,
    ToolExecutor,
    UnitOfWork,
    UsageRepository,
)
from agentos.domain.run import (
    AgentRun,
    AgentStep,
    RunStatus,
    StepAlreadyTerminalError,
    StepStatus,
    StepTransitionError,
)
from agentos.domain.session import Session, SessionAlreadyArchivedError, SessionStatus
from agentos.domain.state_machines import (
    InvalidTransitionError,
    allowed_transitions,
    assert_transition,
    is_terminal,
)
from agentos.domain.task import Task, TaskAlreadyTerminalError, TaskStatus
from agentos.domain.tenant import Tenant, TenantAlreadyDeletedError, TenantStatus
from agentos.domain.usage import UsageCategory, UsageRecord

__all__ = [
    # Approval
    "Approval",
    "ApprovalStatus",
    "ApprovalAlreadyTerminalError",
    # Artifact
    "Artifact",
    "ArtifactType",
    "ArtifactStatus",
    "ArtifactAlreadyTerminalError",
    # Errors
    "ErrorCode",
    "AgentOSError",
    "InvalidArgumentError",
    "MissingRequiredFieldError",
    "PolicyViolationError",
    "QuotaExceededError",
    "NotFoundError",
    "ConflictError",
    "AlreadyTerminalError",
    "OptimisticLockError",
    "DeadlineExceededError",
    "ToolTimeoutError",
    "UnknownSideEffectError",
    "ExternalDependencyError",
    "InternalError",
    # Event
    "AgentEvent",
    "EventType",
    # Loop
    "LoopConfig",
    "MessageRole",
    "ModelMessage",
    "ModelResponse",
    "ToolCall",
    "ToolResult",
    # Ports
    "Clock",
    "IdGenerator",
    "TenantRepository",
    "SessionRepository",
    "TaskRepository",
    "RunRepository",
    "AgentEventStore",
    "AgentEventStoreReader",
    "AgentEventStoreWriter",
    "EventStore",
    "ApprovalRepository",
    "ArtifactRepository",
    "UsageRepository",
    "UnitOfWork",
    "OutboxPort",
    "ModelGateway",
    "ToolExecutor",
    # Run
    "AgentRun",
    "RunStatus",
    "AgentStep",
    "StepStatus",
    "StepTransitionError",
    "StepAlreadyTerminalError",
    # Session
    "Session",
    "SessionStatus",
    "SessionAlreadyArchivedError",
    # Task
    "Task",
    "TaskStatus",
    "TaskAlreadyTerminalError",
    # Tenant
    "Tenant",
    "TenantStatus",
    "TenantAlreadyDeletedError",
    # Usage
    "UsageRecord",
    "UsageCategory",
    # State machines
    "InvalidTransitionError",
    "allowed_transitions",
    "assert_transition",
    "is_terminal",
]
