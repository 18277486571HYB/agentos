"""领域端口（Port）：定义业务层需要的所有外部依赖接口。

规则：
- 此文件只依赖 stdlib 和同包内的纯领域类型，禁止引入 ORM、框架或任何基础设施类。
- 每个 Port 只表达业务语义，可由内存 Fake 实现替换，用于单元测试。
- UnitOfWork 是事务边界的唯一声明点；用例层通过 UnitOfWork 取得各 Repository。
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from agentos.domain.agent import Agent, AgentVersion
from agentos.domain.approval import Approval
from agentos.domain.artifact import Artifact
from agentos.domain.event import AgentEvent
from agentos.domain.loop import LoopConfig, ModelResponse, ToolCall, ToolResult
from agentos.domain.plugin import Plugin, PluginStatus
from agentos.domain.run import AgentRun, AgentStep
from agentos.domain.session import Session
from agentos.domain.task import Task
from agentos.domain.tenant import Tenant
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.tool import Tool, ToolStatus
from agentos.domain.usage import UsageRecord


# ──────────────────────────────────────────────
# 基础工具 Port
# ──────────────────────────────────────────────


@runtime_checkable
class Clock(Protocol):
    """时间来源抽象，便于测试时注入确定性时间。"""

    def now(self) -> datetime:
        """返回当前 UTC 时间。"""
        ...


@runtime_checkable
class IdGenerator(Protocol):
    """UUID 生成抽象，便于测试时注入确定性 ID。"""

    def new_uuid(self) -> uuid.UUID:
        """生成新 UUID。"""
        ...

    def new_str_id(self) -> str:
        """生成新短 ID（用于 operation_id 等字符串标识）。"""
        ...


# ──────────────────────────────────────────────
# Repository Ports
# ──────────────────────────────────────────────


@runtime_checkable
class TenantRepository(Protocol):
    """租户持久化端口。"""

    async def get_by_id(self, tenant_id: str) -> Tenant | None:
        """按 ID 查询租户；不存在时返回 None。"""
        ...

    async def get_by_slug(self, slug: str) -> Tenant | None:
        """按 slug 查询租户。"""
        ...

    async def save(self, tenant: Tenant) -> None:
        """新增或更新租户（幂等）。"""
        ...


@runtime_checkable
class AgentRepository(Protocol):
    """Agent 与 AgentVersion 持久化端口。"""

    async def get_agent(self, agent_id: uuid.UUID, tenant_id: str) -> Agent | None:
        """按 ID 查询 Agent；不存在或不属于该租户时返回 None。"""
        ...

    async def save_agent(self, agent: Agent) -> None:
        """新增或更新 Agent（幂等）。"""
        ...

    async def get_version(
        self, version_id: uuid.UUID, tenant_id: str
    ) -> AgentVersion | None:
        """按 ID 查询 AgentVersion；不存在或不属于该租户时返回 None。"""
        ...

    async def save_version(self, version: AgentVersion) -> None:
        """新增或更新 AgentVersion（幂等）。"""
        ...

    async def list_versions(
        self, agent_id: uuid.UUID, tenant_id: str
    ) -> list[AgentVersion]:
        """列出 Agent 的所有版本，按 version_number 升序。"""
        ...


@runtime_checkable
class SessionRepository(Protocol):
    """Session 持久化端口。"""

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        """按 ID 查询 Session；不存在或不属于该租户时返回 None。"""
        ...

    async def save(self, session: Session) -> None:
        """新增或更新 Session（幂等）。"""
        ...

    async def list_by_agent(
        self,
        agent_id: uuid.UUID,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """分页列出 Agent 下的 Session，按 created_at 降序。"""
        ...


@runtime_checkable
class TaskRepository(Protocol):
    """Task 持久化端口。"""

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> Task | None:
        """按 ID 查询 Task；不存在或不属于该租户时返回 None。"""
        ...

    async def save(self, task: Task) -> None:
        """新增或更新 Task（幂等）。"""
        ...

    async def list_pending(self, *, limit: int = 20) -> list[Task]:
        """返回等待 Worker 拾取的 PENDING Task 列表（跨租户，Worker 拾取用）。"""
        ...

    async def list_by_session(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Task]:
        """分页列出 Session 下的 Task，按 created_at 降序。"""
        ...


@runtime_checkable
class RunRepository(Protocol):
    """AgentRun / AgentStep 持久化端口。"""

    async def get_run(self, run_id: uuid.UUID, tenant_id: str) -> AgentRun | None:
        """按 ID 查询 Run；不存在或不属于该租户时返回 None。"""
        ...

    async def save_run(self, run: AgentRun) -> None:
        """新增或更新 Run（幂等）。"""
        ...

    async def save_step(self, step: AgentStep) -> None:
        """新增或更新 Step（幂等）。"""
        ...

    async def list_steps(
        self, run_id: uuid.UUID, tenant_id: str
    ) -> list[AgentStep]:
        """返回 Run 下的全部 Step，按 step_index 升序。"""
        ...


@runtime_checkable
class EventStore(Protocol):
    """AgentEvent append-only 存储端口。

    事件一旦写入永不修改；sequence 和 version 校验防止并发乱序写入。
    """

    async def append(self, event: AgentEvent, *, expected_sequence: int | None = None) -> None:
        """追加事件；expected_sequence 不匹配时抛出 OptimisticLockError。"""
        ...

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        """加载 Session 的事件流，可从指定 sequence 后分页加载。"""
        ...


@runtime_checkable
class ApprovalRepository(Protocol):
    """人工审批 Approval 持久化端口。"""

    async def get(self, approval_id: uuid.UUID, tenant_id: str) -> Approval | None:
        ...

    async def save(self, approval: Approval) -> None:
        ...

    async def list_pending_by_task(
        self, task_id: uuid.UUID, tenant_id: str
    ) -> list[Approval]:
        ...


@runtime_checkable
class ArtifactRepository(Protocol):
    """Artifact 持久化端口。"""

    async def get(self, artifact_id: uuid.UUID, tenant_id: str) -> Artifact | None:
        ...

    async def save(self, artifact: Artifact) -> None:
        ...

    async def list_by_task(
        self, task_id: uuid.UUID, tenant_id: str
    ) -> list[Artifact]:
        ...


@runtime_checkable
class UsageRepository(Protocol):
    """用量记录持久化端口。"""

    async def save(self, record: UsageRecord) -> None:
        """写入一条用量记录（append-only，不可覆盖）。"""
        ...

    async def sum_tokens_by_tenant(
        self,
        tenant_id: str,
        *,
        since: datetime,
    ) -> int:
        """统计租户在给定时间之后的 token 累计用量，用于配额检查。"""
        ...

    async def sum_tool_calls_by_tenant(
        self,
        tenant_id: str,
        *,
        since: datetime,
    ) -> int:
        """统计租户在给定时间之后的工具调用累计次数，用于配额检查。"""
        ...


@runtime_checkable
class PluginRepository(Protocol):
    """Plugin 持久化端口。"""

    async def get(self, plugin_id: uuid.UUID, tenant_id: str) -> Plugin | None:
        """按 ID 查询 Plugin；不存在或不属于该租户时返回 None。"""
        ...

    async def get_by_name_version(
        self, name: str, version: str, tenant_id: str
    ) -> Plugin | None:
        """按 manifest_name + version 查询；用于上传时去重。"""
        ...

    async def save(self, plugin: Plugin) -> None:
        """新增或更新 Plugin（幂等）。"""
        ...

    async def list_by_tenant(
        self,
        tenant_id: str,
        *,
        status: PluginStatus | None = None,
    ) -> list[Plugin]:
        """列出租户下（含平台内置）的插件，可按状态过滤。"""
        ...


@runtime_checkable
class ToolRepository(Protocol):
    """工具注册表持久化端口。"""

    async def get(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        """按 ID 查询 Tool；不存在或不属于该租户时返回 None。"""
        ...

    async def get_by_name(self, name: str, tenant_id: str) -> Tool | None:
        """按名称查询租户下最新 ACTIVE 版本的 Tool；不存在时返回 None。"""
        ...

    async def save(self, tool: Tool) -> None:
        """新增或更新 Tool（幂等）。"""
        ...

    async def list_by_names(
        self, names: list[str], tenant_id: str
    ) -> list[Tool]:
        """批量按名称查询 ACTIVE 工具，用于推理前加载工具 schema。"""
        ...


@runtime_checkable
class OperationRepository(Protocol):
    """Operation 幂等账本持久化端口。

    外部副作用发出前写入 PENDING，完成后更新为 SUCCESS / FAILED；
    结果不确定时保持 UNKNOWN，由 Recovery 机制异步核查。
    """

    async def get(self, operation_id: str, tenant_id: str) -> Operation | None:
        """按 operation_id 查询；不存在或不属于该租户时返回 None。"""
        ...

    async def save(self, operation: Operation) -> None:
        """新增或更新 Operation（幂等）。"""
        ...

    async def list_unknown(self, *, limit: int = 50) -> list[Operation]:
        """返回处于 UNKNOWN 状态的 Operation 列表，供 Recovery Worker 核查。"""
        ...

# ──────────────────────────────────────────────
# UnitOfWork Port（事务边界）
# ──────────────────────────────────────────────


@runtime_checkable
class UnitOfWork(Protocol):
    """一次业务操作的事务边界。

    用例层通过 async with uow: 确保原子提交；
    提交前可通过 uow.<repository> 访问各 Repository。
    """

    tenants: TenantRepository
    agents: AgentRepository
    sessions: SessionRepository
    tasks: TaskRepository
    runs: RunRepository
    events: EventStore
    approvals: ApprovalRepository
    artifacts: ArtifactRepository
    usage: UsageRepository
    operations: OperationRepository
    tools: ToolRepository
    plugins: PluginRepository
    outbox: OutboxPort

    async def commit(self) -> None:
        """提交当前事务。"""
        ...

    async def rollback(self) -> None:
        """回滚当前事务。"""
        ...

    async def __aenter__(self) -> UnitOfWork:
        ...

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        ...


# ──────────────────────────────────────────────
# Outbox / Inbox Port（可靠消息投递）
# ──────────────────────────────────────────────


@runtime_checkable
class OutboxPort(Protocol):
    """Outbox 消息发布端口：业务事实与待投递消息在同一事务提交。"""

    async def publish(
        self,
        topic: str,
        payload: bytes,
        *,
        idempotency_key: str,
        tenant_id: str,
    ) -> None:
        """将消息写入 Outbox 表（与业务数据同事务），由投递 Worker 异步发出。"""
        ...


# ──────────────────────────────────────────────
# Model / Tool / Capability Port
# ──────────────────────────────────────────────


@runtime_checkable
class ModelGateway(Protocol):
    """LLM 推理端口，解耦具体模型 API。"""

    async def complete(
        self,
        *,
        messages: list[dict[str, object]],
        model_config: dict[str, object],
        loop_config: LoopConfig,
    ) -> ModelResponse:
        """单次非流式推理；超时时抛出 DeadlineExceededError。"""
        ...

    async def stream_complete(
        self,
        *,
        messages: list[dict[str, object]],
        model_config: dict[str, object],
        loop_config: LoopConfig,
    ):  # type: ignore[return]
        """流式推理，返回 AsyncIterator[str]（token 级 delta）。"""
        ...


@runtime_checkable
class ToolExecutor(Protocol):
    """工具执行端口：从工具注册表中分发并执行工具调用。"""

    async def execute(
        self,
        tool_call: ToolCall,
        *,
        tenant_id: str,
        operation_id: str,
        timeout_seconds: float,
    ) -> ToolResult:
        """执行工具调用；超时时抛出 ToolTimeoutError；副作用不确定时抛出 UnknownSideEffectError。"""
        ...


@runtime_checkable
class CapabilityIssuer(Protocol):
    """能力凭证颁发端口：向工具服务颁发短期能力凭证（capability token）。"""

    async def issue(
        self,
        *,
        tenant_id: str,
        capability: str,
        ttl_seconds: int = 300,
    ) -> str:
        """颁发能力凭证，返回不透明的凭证字符串；失败时抛出 ExternalDependencyError。"""
        ...

