"""领域端口（Port）：定义业务层需要的所有外部依赖接口。

规则：
- 此文件只依赖 stdlib 和同包内的纯领域类型，禁止引入 ORM、框架或任何基础设施类。
- 每个 Port 只表达业务语义，可由内存 Fake 实现替换，用于单元测试。
- UnitOfWork 是事务边界的唯一声明点；用例层通过 UnitOfWork 取得各 Repository。
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Collection
from datetime import datetime
from typing import Literal, Protocol, runtime_checkable

from agentos.domain.admin_view import (
    AdminEventSummary,
    AdminPageView,
    AdminRunSummary,
    AdminSessionSummary,
    AdminTaskSummary,
)
from agentos.domain.approval import Approval
from agentos.domain.artifact import Artifact
from agentos.domain.authorization_snapshot import (
    AuthorizationSnapshotState,
    AuthorizationSnapshotSubject,
)
from agentos.domain.event import AgentEvent
from agentos.domain.event_chain import EventNavigationNode
from agentos.domain.event_chunk import EventChunk
from agentos.domain.execution import Execution, ExecutionLease, ExecutionStatus
from agentos.domain.loop import DeltaCallback, LoopConfig, ModelResponse
from agentos.domain.memory import LongTermMemory, MemoryCategory, MemoryScope
from agentos.domain.operation import Operation
from agentos.domain.plugin import Plugin, PluginStatus
from agentos.domain.ports_settings import SettingsRepository
from agentos.domain.run import AgentRun, AgentStep
from agentos.domain.sandbox import SandboxExecutionAudit, TenantCredential
from agentos.domain.session import Session, SessionViewerScope
from agentos.domain.skill import Skill, SkillResource, SkillResourceMeta, SkillStatus
from agentos.domain.subagent import (
    SessionUsageTotals,
    SubAgentDelegation,
    SubAgentStatus,
    SubAgentWaitMode,
)
from agentos.domain.task import RecoveryClaim, Task, TaskStatus
from agentos.domain.tenant import Tenant
from agentos.domain.tool import Tool, ToolOrigin, ToolStatus
from agentos.domain.tool_authorization import ToolGrantAction
from agentos.domain.usage import (
    CostReconciliationItem,
    ToolUsageSummary,
    UsageCategory,
    UsageRecord,
    UsageRecordPage,
    UsageSummary,
)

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

    async def list_all(self) -> list[Tenant]:
        """列出全部租户（平台管理控制面用），按 created_at 降序。"""
        ...

    async def delete(self, tenant_id: uuid.UUID) -> bool:
        """永久删除注册行；返回 False 表示本来就不存在。仅用于永久删除流程。"""
        ...


@runtime_checkable
class SessionRepository(Protocol):
    """Session 持久化端口。"""

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        """按 ID 查询 Session；不存在或不属于该租户时返回 None。"""
        ...

    async def get_for_update(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        """在当前事务中锁定并读取 Session，供并发准入控制使用。"""
        ...

    async def save(self, session: Session) -> None:
        """新增或更新 Session（幂等）。"""
        ...

    async def list_visible(
        self,
        tenant_id: str,
        scope: SessionViewerScope,
        *,
        system_code: str,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """分页列出查看者可见的 Session，按 created_at 降序。"""
        ...

    async def is_visible(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        scope: SessionViewerScope,
        *,
        system_code: str,
    ) -> bool:
        """查看者是否可以看到该 Session；会话不存在时返回 False。"""
        ...


@runtime_checkable
class TaskRepository(Protocol):
    """Task 持久化端口。"""

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> Task | None:
        """按 ID 查询 Task；不存在或不属于该租户时返回 None。"""
        ...

    async def claim_stale_for_recovery(
        self,
        *,
        now: datetime,
        claim_until: datetime,
        limit: int = 50,
    ) -> list[RecoveryClaim]:
        """原子领取租约已过期的 Task，返回递增恢复代次。"""
        ...

    async def list_waiting_for_approval(self, *, limit: int = 100) -> list[RecoveryClaim]:
        """跨租户列举 WAITING 任务（审批兜底重投扫描用）。

        RecoveryClaim 里 session_id 与 recovery_generation 正是重投 EXECUTE
        所需的关联信息，复用它作为轻量行结构，不新建 dataclass。
        """
        ...

    async def list_waiting_execution(
        self, *, before: datetime, limit: int = 100
    ) -> list[RecoveryClaim]:
        """跨租户列举挂起超阈值的 WAITING_EXECUTION 任务（兜底扫描用）。

        waiting_execution 不在 RecoveryScanner 候选内，完成通知驱动的恢复
        一旦丢消息，此查询就是唯一的 liveness 来源。
        """
        ...

    async def bump_generation_for_resume(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
    ) -> RecoveryClaim | None:
        """审批决策后重投：WAITING 任务代次 +1，返回新的关联信息。

        CAS ``status='waiting'``：任务已不在等待（取消/竞态）时返回 None，
        调用方据此跳过重投（决策事实仍保留，由 sweeper 兜底）。
        """
        ...

    async def recover_claimed(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        generation: int,
    ) -> Task | None:
        """仅按 Recovery 代次 CAS 将已领取 Task 重置为 PENDING。"""
        ...

    async def save(self, task: Task) -> None:
        """新增或更新 Task（幂等）。"""
        ...

    async def save_fenced(
        self,
        task: Task,
        *,
        worker_id: str,
        fencing_token: int,
        expected_status: TaskStatus | None = None,
    ) -> bool:
        """仅在当前 Worker 持有有效 fencing lease 时更新 Task。"""
        ...

    async def list_pending(self, *, limit: int = 20) -> list[Task]:
        """返回等待 Worker 拾取的 PENDING Task 列表（跨租户，Worker 拾取用）。"""
        ...

    async def count_active(self, tenant_id: str) -> int:
        """统计租户未结束的 Task 数（PENDING/RUNNING/WAITING/PAUSED）。

        用于套餐的在途任务上限判断：它是跨副本一致的数据库口径，不依赖
        单个进程内的计数器。
        """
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

    async def find_open_by_task(self, *, tenant_id: str, task_id: str) -> AgentRun | None:
        """返回 Task 下尚未终态的 Run；审批恢复续跑时复用，避免产生僵尸 Run。"""
        ...

    async def save_run(self, run: AgentRun) -> None:
        """新增或更新 Run（幂等）。"""
        ...

    async def save_step(self, step: AgentStep) -> None:
        """新增或更新 Step（幂等）。"""
        ...

    async def list_steps(self, run_id: uuid.UUID, tenant_id: str) -> list[AgentStep]:
        """返回 Run 下的全部 Step，按 step_index 升序。"""
        ...


@runtime_checkable
class AgentEventStoreWriter(Protocol):
    """AgentEvent 的持久化写入能力。"""

    async def append(
        self, event: AgentEvent, *, expected_sequence: int | None = None
    ) -> AgentEvent:
        """追加事件并返回带持久化 sequence 的不可变副本。"""
        ...

    async def get_by_id(self, event_id: uuid.UUID, tenant_id: str) -> AgentEvent | None:
        """按事件 ID 和租户读取单条事实事件。"""
        ...


@runtime_checkable
class AgentEventStoreReader(Protocol):
    """AgentEvent 的会话读取能力；可由高速读库或事实库实现。"""

    async def load_session_events(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        after_sequence: int | None = None,
    ) -> list[AgentEvent]:
        """加载 Session 事件流，可从指定 sequence 后分页加载。"""
        ...

    async def latest_sequence(self, session_id: uuid.UUID, tenant_id: str) -> int | None:
        """返回 Session 当前最后一个事件 sequence；没有事件时返回 None。"""
        ...


@runtime_checkable
class AgentEventStore(AgentEventStoreWriter, AgentEventStoreReader, Protocol):
    """AgentEvent 的统一业务存储能力，组合读与写两个端口。"""

    pass


# 临时兼容仓库内旧类型注解；新代码统一使用 AgentEventStore。
EventStore = AgentEventStore


NavigationWalkDirection = Literal["prev", "next"]


@runtime_checkable
class EventNavigationRepository(Protocol):
    """Event Chain 导航投影的持久化能力。

    与 EventStore.append 同事务维护：追加节点时回填前一节点的 next 指针；
    不修改 agent_events（append-only 事实源）。
    """

    async def append_node(self, node: EventNavigationNode) -> None:
        """追加导航节点，并把前一节点的 next_event_id 指向它。"""
        ...

    async def get_node(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        event_id: uuid.UUID,
    ) -> EventNavigationNode | None:
        """读取单个导航节点；事件未进链或不存在时返回 None。"""
        ...

    async def walk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        anchor_event_id: uuid.UUID,
        direction: NavigationWalkDirection,
        steps: int,
    ) -> list[EventNavigationNode]:
        """从锚点沿 direction 最多走 steps 步，返回按 sequence 升序的链上节点。

        结果不包含锚点本身；锚点不在链上或方向尽头时返回空列表。
        """
        ...


@runtime_checkable
class EventChunkRepository(Protocol):
    """Event Chunk Chain 的持久化能力。

    Chunk 由 domain.chunking 从事件正文确定性生成；本仓库只负责按事件
    整体替换（先删后插）与链式读取，不跨来源事件。
    """

    async def replace_for_event(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        source_event_id: uuid.UUID,
        chunks: list[EventChunk],
    ) -> None:
        """按来源事件整体替换 Chunk；chunks 为空时只清理旧行。"""
        ...

    async def get_chunk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        chunk_id: uuid.UUID,
    ) -> EventChunk | None:
        """按 ID 读取 Chunk；租户或会话不匹配时返回 None。"""
        ...

    async def list_by_event(
        self,
        *,
        tenant_id: str,
        source_event_id: uuid.UUID,
    ) -> list[EventChunk]:
        """按 chunk_index 升序返回来源事件的全部 Chunk。"""
        ...

    async def walk(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        anchor_chunk_id: uuid.UUID,
        direction: NavigationWalkDirection,
        steps: int,
    ) -> list[EventChunk]:
        """沿 prev/next 遍历同来源事件的 Chunk，按 chunk_index 升序返回。

        结果不包含锚点本身；不跨来源事件。
        """
        ...


@runtime_checkable
class AdminQueryRepository(Protocol):
    """平台管理控制台只读查询端口（运行监控 / 事件日志）。

    这些查询按 tenant_id 显式寻址（管理面从请求头解析目标租户），
    只读不写；分页语义统一 limit/offset，total 为过滤后总行数。
    """

    async def list_sessions(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminSessionSummary]:
        """分页列出 Session，按 created_at 降序。"""
        ...

    async def list_tasks(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        session_id: uuid.UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminTaskSummary]:
        """分页列出 Task（消息为截断预览），按 created_at 降序。"""
        ...

    async def list_runs(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        session_id: uuid.UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminRunSummary]:
        """分页列出 AgentRun，按 created_at 降序。"""
        ...

    async def list_events(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID | None = None,
        task_id: uuid.UUID | None = None,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        q: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> AdminPageView[AdminEventSummary]:
        """分页查询事件（payload 为截断预览），按 occurred_at 降序。"""
        ...


@runtime_checkable
class ApprovalRepository(Protocol):
    """人工审批 Approval 持久化端口。"""

    async def get(self, approval_id: uuid.UUID, tenant_id: str) -> Approval | None: ...

    async def save(self, approval: Approval) -> None: ...

    async def list_pending_by_task(self, task_id: uuid.UUID, tenant_id: str) -> list[Approval]: ...

    async def select_by_tool_call(
        self, tenant_id: str, task_id: uuid.UUID, tool_call_id: str
    ) -> Approval | None:
        """返回该工具调用最近的审批单（任意状态）；审批闸按它裁决继续/挂起/拒绝。"""
        ...

    async def list_by_task(self, tenant_id: str, task_id: uuid.UUID) -> list[Approval]:
        """返回该任务的全部审批单（全状态）；防重复询问闸按 tool_name 过滤。"""
        ...

    async def list_expired(self, tenant_id: str, before: datetime) -> list[Approval]:
        """返回该租户内已过截止时间仍 PENDING 的审批单（sweeper 过期驱动用）。"""
        ...

    async def list_expired_global(self, before: datetime) -> list[Approval]:
        """跨租户返回已过截止时间仍 PENDING 的审批单（BYPASSRLS 控制通道）。"""
        ...


@runtime_checkable
class ArtifactRepository(Protocol):
    """Artifact 持久化端口。"""

    async def get(self, artifact_id: uuid.UUID, tenant_id: str) -> Artifact | None: ...

    async def save(self, artifact: Artifact) -> None: ...

    async def list_by_task(self, task_id: uuid.UUID, tenant_id: str) -> list[Artifact]: ...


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

    async def list_pending_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        """列出「已结算 token、对账窗口内、尚未写入费用终态」的模型调用。"""
        ...

    async def list_expired_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        """列出「对账窗口已过、仍无权威费用」的调用，供写入放弃标记收敛账本。"""
        ...

    async def summarize_usage(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        session_id: uuid.UUID | None = None,
        model_limit: int = 10,
    ) -> UsageSummary:
        """聚合租户在时间窗口内的 token / 工具调用 / 费用，并给出按模型明细。"""
        ...

    async def summarize_tools(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        session_id: uuid.UUID | None = None,
    ) -> list[ToolUsageSummary]:
        """按工具聚合调用次数（尝试/逻辑调用/成功/失败/未知），不含任何定价。"""
        ...

    async def list_records(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        category: UsageCategory | None = None,
        tool_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> UsageRecordPage:
        """按时间倒序返回用量明细分页。"""
        ...


@runtime_checkable
class PluginRepository(Protocol):
    """Plugin 持久化端口。"""

    async def get(self, plugin_id: uuid.UUID, tenant_id: str) -> Plugin | None:
        """按 ID 查询 Plugin；不存在或不属于该租户时返回 None。"""
        ...

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> Plugin | None:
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
class SkillRepository(Protocol):
    """Skill 持久化端口。

    读取范围：本租户 + 平台 ``__platform__``（RLS 策略已按此配置，
    仓储层 SQL 的 ``tenant_id IN ($1, '__platform__')`` 与之一致）。
    """

    async def get(self, skill_id: uuid.UUID, tenant_id: str) -> Skill | None:
        """按 ID 查询 Skill；不存在或不属于该租户（含平台）时返回 None。"""
        ...

    async def get_by_name_version(self, name: str, version: str, tenant_id: str) -> Skill | None:
        """按 name + version 查询；用于上传去重与平台传播时对齐 id。"""
        ...

    async def save(self, skill: Skill) -> None:
        """新增或更新 Skill（幂等，按 id upsert）。"""
        ...

    async def list_by_tenant(
        self,
        tenant_id: str,
        *,
        status: SkillStatus | None = None,
        names: list[str] | None = None,
    ) -> list[Skill]:
        """列出租户下（含平台）的 Skill，可按状态与名称集合过滤。"""
        ...

    async def get_resource(
        self,
        *,
        skill_id: uuid.UUID,
        path: str,
        tenant_id: str,
    ) -> SkillResource | None:
        """读取 Skill 的单个资源文件；不存在时返回 None。"""
        ...

    async def list_resources(self, *, skill_id: uuid.UUID, tenant_id: str) -> list[SkillResource]:
        """列出 Skill 的全部资源文件（含完整正文，供平台同步与管理端查看）。"""
        ...

    async def list_resource_meta(
        self, *, skill_id: uuid.UUID, tenant_id: str
    ) -> list[SkillResourceMeta]:
        """列出 Skill 的资源轻量元数据（路径、字符数、行数，不传输正文）。"""
        ...

    async def search_resources(
        self,
        *,
        skill_id: uuid.UUID,
        tenant_id: str,
        keyword: str,
        path_prefix: str | None = None,
        limit: int = 20,
    ) -> list[SkillResource]:
        """在单个 Skill 的资源中粗筛包含指定字面量关键词的资源文件。"""
        ...

    async def save_resource(self, resource: SkillResource) -> None:
        """新增或更新资源文件（幂等，按 id upsert）。"""
        ...

    async def delete_resources(self, *, skill_id: uuid.UUID, tenant_id: str) -> None:
        """删除 Skill 的全部资源（重传同版本时先清后写）。"""
        ...


@runtime_checkable
class AuthorizationSnapshotRepository(Protocol):
    """本地授权快照的查询与原子替换端口。"""

    async def state(self, tenant_id: str, system_code: str) -> AuthorizationSnapshotState | None:
        """返回当前已提交快照状态。"""
        ...

    async def authorized_permissions(
        self,
        tenant_id: str,
        user_id: str,
        permission_codes: list[str],
        system_code: str,
    ) -> set[str]:
        """返回当前 READY 快照中用户具备的权限码。"""
        ...

    async def all_grants(
        self,
        tenant_id: str,
        system_code: str,
    ) -> list[tuple[str, str]]:
        """返回当前 READY 快照的完整授权行（user_id, permission_code）。"""
        ...

    async def all_subjects(
        self,
        tenant_id: str,
        system_code: str,
    ) -> list[AuthorizationSnapshotSubject]:
        """返回当前 READY 快照的全部数据可见范围（回填进程内缓存用）。"""
        ...

    async def subject(
        self,
        tenant_id: str,
        system_code: str,
        user_id: str,
    ) -> AuthorizationSnapshotSubject | None:
        """返回单个用户的数据可见范围；无配置时为空。"""
        ...

    async def user_permissions(
        self,
        tenant_id: str,
        system_code: str,
        user_id: str,
    ) -> set[str]:
        """返回单个账号在当前 READY 快照下的全部权限码（执行闸回库构造上下文用）。"""
        ...

    async def replace_snapshot(
        self,
        tenant_id: str,
        system_code: str,
        version: int,
        grants: list[tuple[str, str]],
        subjects: list[AuthorizationSnapshotSubject],
    ) -> None:
        """在当前事务中原子替换授权展开结果与数据可见范围。"""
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

    async def get_any_by_name(self, name: str, tenant_id: str) -> Tool | None:
        """按名称查询该租户下最新版本的 Tool（**不限状态**）。

        存在的理由：内置工具的同步逻辑若只看 ACTIVE，租户下线某工具后会被
        判定为「不存在」而重新创建，下线决定被静默撤销。
        """
        ...

    async def get_raw(self, tool_id: uuid.UUID, tenant_id: str) -> Tool | None:
        """按 ID 查询真实行状态，**不叠加租户下线覆盖**。

        上下线判断必须基于行本身的状态：被覆盖为 disabled 的工具，行状态仍是
        active，只有据此才能区分「本来就没上线」与「本租户已下线」。
        """
        ...

    async def is_overridden(self, tool_id: uuid.UUID, tenant_id: str) -> bool:
        """该租户是否已对此工具设置下线覆盖。"""
        ...

    async def add_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        """记录租户级下线覆盖（幂等）。"""
        ...

    async def remove_override(self, tool_id: uuid.UUID, tenant_id: str) -> None:
        """解除租户级下线覆盖（幂等）。"""
        ...

    async def save(self, tool: Tool) -> None:
        """新增或更新 Tool（幂等）。"""
        ...

    async def list_by_names(self, names: list[str], tenant_id: str) -> list[Tool]:
        """批量按名称查询 ACTIVE 工具，用于推理前加载工具 schema。"""
        ...

    async def search(
        self,
        tenant_id: str,
        *,
        names: Collection[str],
        exclude: Collection[str],
        query: str,
        limit: int,
    ) -> list[Tool]:
        """在给定工具名集合内做关键词全文检索。

        ``names`` 是调用方已判定的可检索范围（会话范围 ∧ 主体授权），收窄在这里
        是为了让「搜得到的工具」恒为「调得动的工具」的子集——检索不能扩权。
        ``exclude`` 是已注入的工具名，避免重复返回。只做关键词匹配（全文检索 +
        子串兜底），不做语义/向量检索。
        """
        ...

    async def list(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Tool]:
        """管理端列表：租户工具 + 平台内置工具，可按来源、状态、关键字与插件过滤。

        ``query`` 对 name / display_name / description 做不区分大小写的模糊匹配，
        通配符按字面处理。``plugin`` 是插件的 manifest_name，只返回该插件声明的工具。
        """
        ...

    async def count(
        self,
        tenant_id: str,
        *,
        origin: ToolOrigin | None = None,
        status: ToolStatus | None = None,
        query: str | None = None,
        plugin: str | None = None,
    ) -> int:
        """与 :meth:`list` 相同过滤条件下的总数。"""
        ...


@runtime_checkable
class ToolAuthorizationRepository(Protocol):
    """OS 基座工具授权端口：工具侧的范围配置与执行期判定。

    授权键是工具名而非工具 id：工具版本升级或内置工具重同步换 id 后授权仍然有效。
    用户侧的权限不落在这里——它来自 chat-auth 的授权副本。
    """

    async def authorized_names(
        self, tenant_id: str, user_id: str, names: list[str], *, system_code: str
    ) -> set[str]:
        """按默认拒绝的判定公式，返回 names 中该用户确实可用的工具名。

        ``system_code`` 用于读取 chat-auth 同步来的授权副本（数据可见范围）。
        """
        ...

    async def list_dept_scope(self, tenant_id: str, name: str) -> list[str]:
        """返回某工具限定的部门集合；空列表表示不限定部门。"""
        ...

    async def replace_dept_scope(self, tenant_id: str, name: str, dept_ids: list[str]) -> None:
        """整体替换某工具的部门范围；传空列表表示取消限定。"""
        ...

    async def list_role_scope(self, tenant_id: str, name: str) -> list[str]:
        """返回某工具限定的角色编码；空列表表示不限定角色。"""
        ...

    async def replace_role_scope(self, tenant_id: str, name: str, role_codes: list[str]) -> None:
        """整体替换某工具的角色范围；传空列表表示取消限定。"""
        ...

    async def record_audit(
        self,
        tenant_id: str,
        tool_name: str,
        action: ToolGrantAction,
        *,
        user_id: str = "",
        old_value: dict[str, object] | None = None,
        new_value: dict[str, object] | None = None,
        actor: str = "",
        reason: str = "",
    ) -> None:
        """追加一条授权变更审计（append-only）。"""
        ...


@runtime_checkable
class SubAgentRepository(Protocol):
    """Sub-Agent 委派链路与调用树聚合查询端口。"""

    async def save(self, delegation: SubAgentDelegation) -> SubAgentDelegation:
        """持久化新建的 Sub-Agent 委派记录。"""
        ...

    async def get_by_parent_tool_call(
        self, tenant_id: str, parent_task_id: uuid.UUID, parent_tool_call_id: str
    ) -> SubAgentDelegation | None:
        """按父 Task 与触发 tool_call_id 查询幂等记录。"""
        ...

    async def get_by_child_task(
        self, tenant_id: str, child_task_id: uuid.UUID
    ) -> SubAgentDelegation | None:
        """按子 Task ID 反查所属委派记录。"""
        ...

    async def get_by_child_session(
        self, tenant_id: str, parent_session_id: uuid.UUID, child_session_id: uuid.UUID
    ) -> SubAgentDelegation | None:
        """在父会话边界内按 child_session_id 查询委派记录。"""
        ...

    async def list_by_parent_session(
        self, tenant_id: str, parent_session_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        """列出某个父会话派生的全部子 Agent 委派记录。"""
        ...

    async def list_awaiting_by_parent_task(
        self, tenant_id: str, parent_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        """列出当前父任务正在挂起等待的未终态子 Agent。"""
        ...

    async def list_running_by_parent_task(
        self, tenant_id: str, parent_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        """列出当前父任务名下所有仍在运行中的子 Agent（用于级联取消）。"""
        ...

    async def count_by_parent_task(self, tenant_id: str, parent_task_id: uuid.UUID) -> int:
        """统计单个父任务已派生的子 Agent 总数（数量护栏）。"""
        ...

    async def list_by_root_task(
        self, tenant_id: str, root_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        """查询整棵调用树（同一 root_task_id）的全部子 Agent 委派。"""
        ...

    async def mark_awaiting(
        self,
        tenant_id: str,
        delegation_ids: list[uuid.UUID],
        *,
        parent_task_id: uuid.UUID,
        wait_mode: SubAgentWaitMode,
        wait_group_id: str,
        updated_at: datetime,
    ) -> None:
        """将运行中的子 Agent 标记为被父任务等待（用于 wait_all / wait_any）。"""
        ...

    async def clear_wait_group(
        self,
        tenant_id: str,
        parent_task_id: uuid.UUID,
        wait_group_id: str,
        *,
        updated_at: datetime,
    ) -> None:
        """在 wait_any 命中首个完成子 Agent 时解除同组其余等待标记。"""
        ...

    async def update_terminal_by_child_task(
        self,
        tenant_id: str,
        child_task_id: uuid.UUID,
        *,
        status: SubAgentStatus,
        result_summary: str | None,
        finished_at: datetime,
    ) -> SubAgentDelegation | None:
        """当子 Task 进入终态时同步更新委派状态并清除 awaiting_parent。"""
        ...

    async def update_for_new_turn(
        self,
        tenant_id: str,
        delegation_id: uuid.UUID,
        *,
        parent_task_id: uuid.UUID,
        child_task_id: uuid.UUID,
        prompt: str,
        awaiting_parent: bool,
        wait_mode: SubAgentWaitMode,
        wait_group_id: str | None,
        updated_at: datetime,
        parent_tool_call_id: str,
    ) -> SubAgentDelegation | None:
        """Continuable 子会话收到追问发起新一轮 Task 时更新委托记录。"""
        ...

    async def sum_usage_by_sessions(
        self, tenant_id: str, session_ids: list[uuid.UUID]
    ) -> dict[uuid.UUID, SessionUsageTotals]:
        """按 session_id 批量汇总调用树的 Token、费用与工具调用统计。"""
        ...


@runtime_checkable
class MemoryRepository(Protocol):
    """跨会话长期记忆持久化端口（含租户隔离与软删除语义）。"""

    async def upsert(self, memory: LongTermMemory) -> LongTermMemory:
        """写入记忆；相同 (tenant_id, scope, user_id, memory_key) 的活跃条目幂等覆盖。"""
        ...

    async def get(self, memory_id: uuid.UUID, tenant_id: str) -> LongTermMemory | None:
        """按 ID 读取处于 active 状态的长期记忆；不存在返回 None。"""
        ...

    async def search(
        self,
        tenant_id: str,
        *,
        user_id: str | None = None,
        scope: MemoryScope | None = None,
        category: MemoryCategory | None = None,
        query: str = "",
        limit: int = 20,
        offset: int = 0,
    ) -> list[LongTermMemory]:
        """按租户/用户/作用域/分类与关键词检索活跃记忆，按重要度与更新时间倒序。"""
        ...

    async def touch(
        self,
        tenant_id: str,
        memory_ids: list[uuid.UUID],
        accessed_at: datetime,
    ) -> None:
        """批量刷新被检索命中的记忆最后访问时间。"""
        ...

    async def soft_delete(
        self,
        tenant_id: str,
        *,
        memory_id: uuid.UUID | None = None,
        scope: MemoryScope | None = None,
        user_id: str | None = None,
        memory_key: str | None = None,
        updated_at: datetime,
    ) -> bool:
        """软删除匹配记忆；至少删除一条时返回 True。"""
        ...


@runtime_checkable
class CredentialRepository(Protocol):
    """租户加密托管凭证持久化端口（仅存信封密文，不存明文）。"""

    async def upsert(self, credential: TenantCredential) -> TenantCredential:
        """创建或按 (tenant_id, name) 幂等轮换加密凭证。"""
        ...

    async def get_by_name(self, tenant_id: str, name: str) -> TenantCredential | None:
        """按租户与凭证名称查询（含 revoked 供状态判定）。"""
        ...

    async def get_by_id(self, credential_id: uuid.UUID, tenant_id: str) -> TenantCredential | None:
        """按 ID 与租户查询加密凭证。"""
        ...

    async def list_by_tenant(
        self, tenant_id: str, *, include_revoked: bool = False
    ) -> list[TenantCredential]:
        """列出租户下的托管凭证。"""
        ...

    async def revoke(
        self, credential_id: uuid.UUID, tenant_id: str, *, updated_at: datetime
    ) -> bool:
        """吊销指定凭证；命中并更新返回 True。"""
        ...


@runtime_checkable
class SandboxAuditRepository(Protocol):
    """沙箱执行审计持久化端口（append-only）。"""

    async def record(self, audit: SandboxExecutionAudit) -> None:
        """写入一条沙箱执行审计记录。"""
        ...

    async def list_by_tenant(
        self, tenant_id: str, *, limit: int = 50, offset: int = 0
    ) -> list[SandboxExecutionAudit]:
        """分页列出租户沙箱执行审计，按时间倒序。"""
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


@runtime_checkable
class ExecutionRepository(Protocol):
    """Execution 执行生命周期持久化端口。

    Execution 是一次具体工具调用的独立执行记录：Agent 提交、Execution Worker
    领取执行、完成后恢复 Agent。恢复语义：按 (tenant_id, task_id, tool_call_id)
    精确找回，SUCCEEDED 免重执行，UNKNOWN 禁止盲目重试。
    """

    async def insert(self, execution: Execution) -> bool:
        """新增 QUEUED 执行记录；幂等键冲突时返回 False（已存在）。

        由数据库 UNIQUE(tenant_id, idempotency_key) 兜底并发提交。
        """
        ...

    async def insert_with_operation_id(self, execution: Execution, operation_id: str) -> bool:
        """插入执行记录并把 operation_id 覆写为调用方派生的稳定值。

        调用方（Loop 预检）已建账本时使用：Execution 与 Operation 一一对应。
        """
        ...

    async def get(self, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        """按 id 查询执行记录；不存在或不属于该租户时返回 None。"""
        ...

    async def get_by_tool_call(
        self, *, tenant_id: str, task_id: uuid.UUID, tool_call_id: str
    ) -> Execution | None:
        """按工具调用关联查询（恢复路径：找回原执行，不重新提交）。"""
        ...

    async def save_status(self, execution: Execution) -> bool:
        """按预期状态 CAS 更新执行记录（inline 同步路径，无 lease 校验）。

        WHERE id AND status = execution.status 迁移前的预期状态；
        未命中返回 False。
        """
        ...

    async def save_status_cas(
        self,
        execution: Execution,
        *,
        expected_status: ExecutionStatus,
    ) -> bool:
        """带显式预期状态的 CAS 更新（inline 同步路径）。

        WHERE id AND status = expected_status；未命中返回 False。
        """
        ...

    async def save_status_if_lease_expired(
        self,
        execution: Execution,
        *,
        expected_status: ExecutionStatus,
    ) -> bool:
        """仅当 Execution Lease 已缺失或过期时按预期状态 CAS 更新（Recovery 收敛专用）。

        避免 Recovery 误杀仍在续租的活 Worker；租约仍有效或状态不匹配时返回 False。
        """
        ...

    async def save_status_fenced(
        self,
        execution: Execution,
        *,
        worker_id: str,
        fencing_token: int,
        expected_status: ExecutionStatus | None = None,
    ) -> bool:
        """fenced 更新：事务内校验有效 Execution Lease 后写入（durable 路径）。

        校验 execution_leases 的 worker_id + fencing_token + expires_at > NOW()；
        任一不匹配或 expected_status CAS 未命中返回 False，禁止写入。
        """
        ...

    async def claim_queued(
        self,
        *,
        worker_id: str,
        fencing_token: int,
        limit: int,
    ) -> list[Execution]:
        """原子领取一批 QUEUED 执行（FOR UPDATE SKIP LOCKED，QUEUED→RUNNING）。"""
        ...

    async def requeue_stale(
        self,
        *,
        limit: int,
    ) -> list[Execution]:
        """领取一批 RUNNING 但 Execution Lease 已过期的执行并重排队（attempt+1）。

        仅本地可幂等重试的任务；调用方（ExecutionRecovery）需检查 attempts。
        """
        ...

    async def requeue_by_id(self, *, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        """按精确 id 原子重排队一条过期执行；未命中返回 None。

        SQL 侧校验 RUNNING / attempt 上限 / lease 过期；attempt 由 SQL 递增，
        重排队与消息发布在同一事务原子生效。
        """
        ...

    async def list_by_task(self, tenant_id: str, task_id: uuid.UUID) -> list[Execution]:
        """列出任务的全部执行记录（审计/恢复判断）。"""
        ...

    async def list_pending_by_task(self, tenant_id: str, task_id: uuid.UUID) -> list[Execution]:
        """列出任务仍在等待真实结果的执行（queued/running/cancel_requested）。

        Completion Handler 判断「批次是否全部完成」的唯一依据。
        """
        ...

    async def list_stale_running(self, *, before: datetime, limit: int) -> list[Execution]:
        """列出 RUNNING 且心跳早于 before 的执行（Recovery 扫描候选）。"""
        ...

    async def heartbeat(self, execution_id: uuid.UUID, tenant_id: str) -> None:
        """更新心跳时间戳（Worker 续租时同步调用）。"""
        ...


@runtime_checkable
class ExecutionLeaseRepository(Protocol):
    """Execution Lease 持久化端口（独立于 Task Lease，独立 fencing token）。

    保护工具执行的生命周期：Worker 崩溃/卡死后由 Execution Recovery 接管。
    """

    async def acquire(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        ttl_seconds: int,
    ) -> ExecutionLease:
        """获取租约；已被持有且未超时（接管判定 expires_at < NOW()）时抛冲突。

        接管时 fencing_token + 1；时间统一取数据库 NOW()。
        """
        ...

    async def renew(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
        ttl_seconds: int,
    ) -> ExecutionLease:
        """续租；token 不匹配或已过期时抛出失效错误（到期即失去执行权）。"""
        ...

    async def release(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> None:
        """释放租约；token 不匹配时静默忽略（已被接管）。"""
        ...

    async def assert_current(self, lease: ExecutionLease) -> None:
        """确认 lease 仍是当前有效 token；失效后禁止继续业务写入。"""
        ...

    async def get(self, execution_id: uuid.UUID) -> ExecutionLease | None:
        """查询当前租约；不存在时返回 None。"""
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
    sessions: SessionRepository
    tasks: TaskRepository
    runs: RunRepository
    events: EventStore
    event_navigation: EventNavigationRepository
    event_chunks: EventChunkRepository
    approvals: ApprovalRepository
    artifacts: ArtifactRepository
    usage: UsageRepository
    operations: OperationRepository
    executions: ExecutionRepository
    tools: ToolRepository
    tool_auth: ToolAuthorizationRepository
    authorization_snapshot: AuthorizationSnapshotRepository
    plugins: PluginRepository
    skills: SkillRepository
    subagents: SubAgentRepository
    memories: MemoryRepository
    credentials: CredentialRepository
    sandbox_audits: SandboxAuditRepository
    settings: SettingsRepository
    outbox: OutboxPort
    admin_queries: AdminQueryRepository

    async def lock_task_lease(
        self,
        *,
        task_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> bool:
        """在当前事务中锁定并验证 Task lease，供 fencing 写入使用。"""
        ...

    async def lock_execution_lease(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> bool:
        """在当前事务中锁定并验证 Execution lease，供 fenced 终态写入使用。"""
        ...

    async def commit(self) -> None:
        """提交当前事务。"""
        ...

    async def rollback(self) -> None:
        """回滚当前事务。"""
        ...

    async def __aenter__(self) -> UnitOfWork: ...

    async def __aexit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None: ...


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
    ) -> AsyncIterator[str]:
        """流式推理，返回 AsyncIterator[str]（token 级 delta）。"""
        ...

    async def stream_complete_response(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[object],
        model_config: dict[str, object],
        loop_config: LoopConfig,
        timeout_seconds: float = 120.0,
        on_delta: DeltaCallback | None = None,
    ) -> ModelResponse:
        """结构化流式推理；返回完整响应并可发出增量 delta。"""
        ...
