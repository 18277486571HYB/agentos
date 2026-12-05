"""Execution 执行实体：一次具体工具调用的独立持久化生命周期。

规则：只依赖 stdlib 和纯类型，禁止引入框架或基础设施依赖。
不变量：
  - id 是执行全生命周期的稳定标识；恢复时按 (tenant_id, task_id, tool_call_id)
    精确找回，不重新生成。
  - idempotency_key 是提交幂等键，UNIQUE(tenant_id, idempotency_key) 由数据库兜底；
    同一 ToolCall 恢复重提不会产生第二行。
  - 状态迁移只能通过实体方法完成，禁止在任何外部代码直接改 status。
  - UNKNOWN 表示执行已发出但结果不确定，禁止盲目重试，须核查。
  - CANCEL_REQUESTED 不等于 CANCELLED：必须由执行后端确认真实停止后才可迁移。
  - Execution 与 Operation 职责分离：Execution 管执行生命周期（排队/租约/恢复），
    Operation 管外部副作用幂等账本；一个 Execution 关联恰好一个 Operation。

与 Task Lease 的关系：ExecutionLease 保护工具执行权，Task Lease 保护 AgentRun
执行权，两者独立建表、独立 fencing token，生命周期完全不同。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class ExecutionStatus(StrEnum):
    """Execution 生命周期状态。

    状态迁移：
        QUEUED  → RUNNING / CANCELLED          : Worker 领取 / 提交后取消（未开始）
        RUNNING → SUCCEEDED / FAILED / TIMED_OUT / CANCEL_REQUESTED / UNKNOWN
        CANCEL_REQUESTED → CANCELLED / SUCCEEDED / FAILED / TIMED_OUT
            : 取消请求已发出但工具可能先行完成——完成结果仍然有效；
              只有后端确认真实停止才迁移到 CANCELLED。
        SUCCEEDED / FAILED / CANCELLED / TIMED_OUT / UNKNOWN : 终态。
    """

    QUEUED = "queued"  # 已创建，等待 Worker 领取
    RUNNING = "running"  # 已被 Worker 领取，执行中
    SUCCEEDED = "succeeded"  # 执行成功，终态
    FAILED = "failed"  # 执行失败（可按重试策略重试），终态
    CANCEL_REQUESTED = "cancel_requested"  # 取消已请求，等待后端确认
    CANCELLED = "cancelled"  # 后端确认已停止，终态
    TIMED_OUT = "timed_out"  # 执行超时，终态
    UNKNOWN = "unknown"  # 执行已发出但结果不确定，禁止盲目重试，须核查，终态


class ExecutionMode(StrEnum):
    """执行模式：决定由哪种资源池承载。

    PROCESS / REMOTE 为预留枚举（远程异步任务、独立子进程），第一阶段不实现。
    """

    INLINE = "inline"  # 提交事务内同步执行（短工具，不过消息队列）
    ASYNC = "async"  # 异步 I/O（HTTP / MCP 会话）
    THREAD = "thread"  # 同步阻塞 I/O / CPU（线程池，不可硬终止）
    PROCESS = "process"  # 独立子进程（预留）
    REMOTE = "remote"  # 第三方异步任务（预留）


_TERMINAL_EXECUTION_STATUSES: frozenset[ExecutionStatus] = frozenset(
    {
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.CANCELLED,
        ExecutionStatus.TIMED_OUT,
        ExecutionStatus.UNKNOWN,
    }
)

# 等待真实结果的状态：恢复 Agent 时这些状态都不允许把 Task 当作"可继续"
_PENDING_EXECUTION_STATUSES: frozenset[ExecutionStatus] = frozenset(
    {ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED}
)


class InvalidExecutionTransitionError(Exception):
    """Execution 状态迁移违反状态机时抛出。"""


@dataclass(frozen=True, slots=True)
class Execution:
    """一次具体工具调用的执行生命周期记录。

    恢复语义：Agent 崩溃恢复时按 (tenant_id, task_id, tool_call_id) 查本记录——
    SUCCEEDED 直接读取结果注入 ToolResult，RUNNING/QUEUED 继续挂起等待，
    UNKNOWN 进入核查流程禁止重新提交。
    """

    id: uuid.UUID
    tenant_id: str
    user_id: str | None
    task_id: uuid.UUID
    run_id: uuid.UUID | None
    step_id: str | None
    tool_call_id: str  # 模型返回的 ToolCall ID（非 UUID）
    operation_id: str  # 关联 Operation（副作用幂等账本），约定 = str(id)
    tool_name: str
    mode: ExecutionMode
    status: ExecutionStatus
    worker_id: str | None  # 当前/最近持有的执行 Worker
    fencing_token: int  # Execution Lease 的代际戳，独立于 Task Lease
    attempt: int  # 当前尝试次数（recovery 重排队时 +1）
    max_attempts: int
    timeout_seconds: int | None  # None = 回落 LoopConfig.tool_timeout_seconds
    idempotency_key: str  # 提交幂等键，UNIQUE(tenant_id, idempotency_key)
    external_ref: str | None  # 第三方任务 ID（remote 模式）
    result_ref: str | None  # 结果 Artifact 引用
    result: dict[str, Any] | None  # 内联结果（小结果直接落库）
    progress: dict[str, Any]  # 执行进度
    error: str | None
    created_at: datetime
    started_at: datetime | None
    heartbeat_at: datetime | None
    finished_at: datetime | None

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        task_id: uuid.UUID,
        tool_call_id: str,
        tool_name: str,
        mode: ExecutionMode,
        idempotency_key: str,
        user_id: str | None = None,
        run_id: uuid.UUID | None = None,
        step_id: str | None = None,
        operation_id: str | None = None,
        max_attempts: int = 3,
        timeout_seconds: int | None = None,
        execution_id: uuid.UUID | None = None,
    ) -> Execution:
        """工厂方法：创建 QUEUED 状态的执行记录。

        operation_id 缺省派生自 execution id：恢复同一 ToolCall 时按执行记录
        反查即可找到原 Operation，不再依赖每次调用随机生成的 UUID。
        """
        if not tenant_id.strip():
            raise ValueError("tenant_id 不能为空")
        if not tool_call_id.strip():
            raise ValueError("tool_call_id 不能为空")
        if not tool_name.strip():
            raise ValueError("tool_name 不能为空")
        if not idempotency_key.strip():
            raise ValueError("idempotency_key 不能为空")
        if max_attempts < 1:
            raise ValueError(f"max_attempts 必须 >= 1，当前值：{max_attempts}")
        if timeout_seconds is not None and (timeout_seconds < 1 or timeout_seconds > 3600):
            raise ValueError(f"timeout_seconds 必须在 1..3600 之间，当前值：{timeout_seconds}")
        exec_id = execution_id or uuid.uuid4()
        now = datetime.now(UTC)
        return cls(
            id=exec_id,
            tenant_id=tenant_id,
            user_id=user_id,
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
            tool_call_id=tool_call_id,
            operation_id=operation_id or str(exec_id),
            tool_name=tool_name,
            mode=mode,
            status=ExecutionStatus.QUEUED,
            worker_id=None,
            fencing_token=0,
            attempt=0,
            max_attempts=max_attempts,
            timeout_seconds=timeout_seconds,
            idempotency_key=idempotency_key,
            external_ref=None,
            result_ref=None,
            result=None,
            progress={},
            error=None,
            created_at=now,
            started_at=None,
            heartbeat_at=None,
            finished_at=None,
        )

    # ── 状态迁移（集中在本实体，禁止外部直接改 status）──────────────────

    def start(self, *, worker_id: str, fencing_token: int) -> Execution:
        """Worker 领取执行：QUEUED → RUNNING。"""
        if self.status != ExecutionStatus.QUEUED:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 QUEUED 可以开始执行，当前 {self.status}"
            )
        return replace(
            self,
            status=ExecutionStatus.RUNNING,
            worker_id=worker_id,
            fencing_token=fencing_token,
            attempt=self.attempt + 1,
            started_at=datetime.now(UTC),
            heartbeat_at=datetime.now(UTC),
        )

    def mark_succeeded(
        self, *, result: dict[str, Any] | None = None, result_ref: str | None = None
    ) -> Execution:
        """执行成功。取消已请求但工具先行完成时结果仍然有效。"""
        if self.status not in {ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED}:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 状态 {self.status} 不允许迁移到 SUCCEEDED"
            )
        return replace(
            self,
            status=ExecutionStatus.SUCCEEDED,
            result=result,
            result_ref=result_ref,
            finished_at=datetime.now(UTC),
        )

    def mark_failed(self, *, error: str) -> Execution:
        """执行失败（副作用未发生或确认失败，可按重试策略重试）。"""
        if self.status not in {ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED}:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 RUNNING / CANCEL_REQUESTED 可以失败，当前 {self.status}"
            )
        return replace(
            self,
            status=ExecutionStatus.FAILED,
            error=error,
            finished_at=datetime.now(UTC),
        )

    def mark_timed_out(self, *, error: str = "") -> Execution:
        """执行超时：真实执行超过上限（与排队超时区分）。

        与状态机一致：RUNNING 与 CANCEL_REQUESTED 均可超时（取消请求已
        发出但后端检测到执行已超限时，超时事实优先于等待取消确认）。
        """
        if self.status not in {ExecutionStatus.RUNNING, ExecutionStatus.CANCEL_REQUESTED}:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 RUNNING/CANCEL_REQUESTED 可以超时，当前 {self.status}"
            )
        return replace(
            self,
            status=ExecutionStatus.TIMED_OUT,
            error=error or "执行超时",
            finished_at=datetime.now(UTC),
        )

    def mark_unknown(self, *, error: str = "") -> Execution:
        """执行已发出但结果不确定：禁止盲目重试，须核查。"""
        if self.status != ExecutionStatus.RUNNING:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 RUNNING 可以转 UNKNOWN，当前 {self.status}"
            )
        return replace(
            self,
            status=ExecutionStatus.UNKNOWN,
            error=error or "执行结果不确定",
            finished_at=datetime.now(UTC),
        )

    def request_cancel(self) -> Execution:
        """请求取消：QUEUED/RUNNING → CANCEL_REQUESTED（QUEUED 直接 CANCELLED 由调用方决定）。"""
        if self.status not in {ExecutionStatus.QUEUED, ExecutionStatus.RUNNING}:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 QUEUED / RUNNING 可以请求取消，当前 {self.status}"
            )
        return replace(self, status=ExecutionStatus.CANCEL_REQUESTED)

    def mark_cancelled(self) -> Execution:
        """后端确认真实停止后迁移。禁止从未开始/已完成的状态伪造取消。"""
        if self.status not in {ExecutionStatus.QUEUED, ExecutionStatus.CANCEL_REQUESTED}:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 QUEUED/CANCEL_REQUESTED 可以确认取消，当前 {self.status}"
            )
        return replace(self, status=ExecutionStatus.CANCELLED, finished_at=datetime.now(UTC))

    def cancel_queued(self) -> Execution:
        """QUEUED 直接取消：尚未开始执行，无需后端确认。"""
        if self.status != ExecutionStatus.QUEUED:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 QUEUED 可以直接取消，当前 {self.status}"
            )
        return replace(self, status=ExecutionStatus.CANCELLED, finished_at=datetime.now(UTC))

    def renew_heartbeat(self) -> Execution:
        """续租时同步心跳时间戳。"""
        return replace(self, heartbeat_at=datetime.now(UTC))

    def requeue(self) -> Execution:
        """恢复重排队：attempt +1 回到 QUEUED，等待下一次领取。

        只允许本地可幂等重试的任务（inline/thread 无副作用已发出的情况）。
        UNKNOWN 禁止 requeue。
        """
        if self.status != ExecutionStatus.RUNNING:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 只有 RUNNING 可以重排队，当前 {self.status}"
            )
        if self.attempt >= self.max_attempts:
            raise InvalidExecutionTransitionError(
                f"Execution {self.id} 重试次数已用尽（{self.attempt}/{self.max_attempts}）"
            )
        return replace(
            self,
            status=ExecutionStatus.QUEUED,
            worker_id=None,
            fencing_token=0,
            attempt=self.attempt + 1,
            started_at=None,
            heartbeat_at=None,
        )

    # ── 查询属性 ────────────────────────────────────────────────────────

    @property
    def is_terminal(self) -> bool:
        return self.status in _TERMINAL_EXECUTION_STATUSES

    @property
    def is_pending(self) -> bool:
        """是否仍在等待真实结果（恢复 Agent 时不能继续推理）。"""
        return self.status in _PENDING_EXECUTION_STATUSES

    @property
    def attempts_exhausted(self) -> bool:
        return self.attempt >= self.max_attempts


@dataclass(frozen=True, slots=True)
class ExecutionLease:
    """Execution 的执行租约快照（独立于 Task Lease）。

    fencing_token 每次接管 +1；写执行状态前必须校验 token 与租约有效期。
    """

    execution_id: uuid.UUID
    worker_id: str
    fencing_token: int
    acquired_at: datetime
    expires_at: datetime
