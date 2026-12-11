"""PostgresUnitOfWork：基于 asyncpg 实现 UnitOfWork Port（事务边界）。

规则：
- 在 __aenter__ 时获取 Connection 并 BEGIN，所有 Repository 共享同一 Connection。
  连接来源是 pool_provider:无参可调用,返回本次事务用的池——多库分租户
  部署下按当前租户上下文路由(TenantPoolManager),单库模式就是固定主池。
- commit() 和 rollback() 由用例层显式调用；__aexit__ 在异常时自动 rollback，正常退出不自动提交。
- 禁止在 Repository 中直接持有 Pool；所有 SQL 执行通过共享 Connection 保证原子性。
- 此类是步骤四唯一允许同时引用所有 Repository 实现的组合点。
- RLS 配合：BEGIN 后若当前作用域存在租户上下文（infrastructure/postgres/tenant_context），
  注入事务级 app.tenant_id；未设置时不注入，由数据库 RLS 策略 fail-closed。
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from pathlib import Path
from types import TracebackType

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.admin_query_repository import PostgresAdminQueryRepository
from agentos.infrastructure.postgres.approval_repository import PostgresApprovalRepository
from agentos.infrastructure.postgres.artifact_repository import PostgresArtifactRepository
from agentos.infrastructure.postgres.authorization_snapshot_repository import (
    PostgresAuthorizationSnapshotRepository,
)
from agentos.infrastructure.postgres.credential_repository import PostgresCredentialRepository
from agentos.infrastructure.postgres.event_chunk_repository import (
    PostgresEventChunkRepository,
)
from agentos.infrastructure.postgres.event_navigation_repository import (
    PostgresEventNavigationRepository,
)
from agentos.infrastructure.postgres.event_store import PostgresAgentEventStore
from agentos.infrastructure.postgres.execution_repository import PostgresExecutionRepository
from agentos.infrastructure.postgres.memory_repository import PostgresMemoryRepository
from agentos.infrastructure.postgres.operation_repository import PostgresOperationRepository
from agentos.infrastructure.postgres.outbox_repository import PostgresOutboxRepository
from agentos.infrastructure.postgres.plugin_repository import PostgresPluginRepository
from agentos.infrastructure.postgres.run_repository import PostgresRunRepository
from agentos.infrastructure.postgres.sandbox_audit_repository import PostgresSandboxAuditRepository
from agentos.infrastructure.postgres.session_repository import PostgresSessionRepository
from agentos.infrastructure.postgres.settings_repository import PostgresSettingsRepository
from agentos.infrastructure.postgres.skill_repository import PostgresSkillRepository
from agentos.infrastructure.postgres.subagent_repository import PostgresSubAgentRepository
from agentos.infrastructure.postgres.task_repository import PostgresTaskRepository
from agentos.infrastructure.postgres.tenant_context import current_tenant_id
from agentos.infrastructure.postgres.tenant_repository import PostgresTenantRepository
from agentos.infrastructure.postgres.tool_authorization_repository import (
    PostgresToolAuthorizationRepository,
)
from agentos.infrastructure.postgres.tool_repository import PostgresToolRepository
from agentos.infrastructure.postgres.usage_repository import PostgresUsageRepository

_SQL_LEASE_LOCK = (Path(__file__).parent / "sql" / "lease_lock_current.sql").read_text(
    encoding="utf-8"
)
_SQL_EXECUTION_LEASE_LOCK = (
    Path(__file__).parent / "sql" / "execution_lease_lock_current.sql"
).read_text(encoding="utf-8")


class PostgresUnitOfWork:
    """asyncpg 实现的 UnitOfWork。

    async with uow: 保证所有 Repository 操作在同一数据库事务内完成。
    正常路径：用例层显式调用 await uow.commit()；
    异常路径：__aexit__ 自动 rollback，Connection 归还 Pool。
    """

    def __init__(self, pool: asyncpg.Pool | Callable[[], asyncpg.Pool]) -> None:
        # 兼容两种注入:直接传池(单库/测试),或传 provider(多库按租户路由)。
        self._pool_provider: Callable[[], asyncpg.Pool] = pool if callable(pool) else (lambda: pool)
        # 以下属性在 __aenter__ 后可用
        self._conn: asyncpg.Connection
        self.tenants: PostgresTenantRepository
        self.sessions: PostgresSessionRepository
        self.tasks: PostgresTaskRepository
        self.runs: PostgresRunRepository
        self.events: PostgresAgentEventStore
        self.event_navigation: PostgresEventNavigationRepository
        self.event_chunks: PostgresEventChunkRepository
        self.approvals: PostgresApprovalRepository
        self.artifacts: PostgresArtifactRepository
        self.usage: PostgresUsageRepository
        self.operations: PostgresOperationRepository
        self.executions: PostgresExecutionRepository
        self.outbox: PostgresOutboxRepository
        self.tools: PostgresToolRepository
        self.tool_auth: PostgresToolAuthorizationRepository
        self.authorization_snapshot: PostgresAuthorizationSnapshotRepository
        self.plugins: PostgresPluginRepository
        self.skills: PostgresSkillRepository
        self.subagents: PostgresSubAgentRepository
        self.memories: PostgresMemoryRepository
        self.credentials: PostgresCredentialRepository
        self.sandbox_audits: PostgresSandboxAuditRepository
        self.settings: PostgresSettingsRepository
        self.admin_queries: PostgresAdminQueryRepository

    async def __aenter__(self) -> PostgresUnitOfWork:
        pool = await self._resolve_pool()
        self._conn = await pool.acquire()
        await self._conn.execute("BEGIN")
        # RLS 配合：把当前作用域租户注入事务级变量，数据库策略据此过滤行。
        # 未进入租户作用域时不注入（app.tenant_id 保持未设置，RLS fail-closed）。
        tenant_id = current_tenant_id()
        if tenant_id is not None:
            await self._conn.execute("SELECT set_config('app.tenant_id', $1, true)", tenant_id)
        # 所有 Repository 共享同一 Connection，保证事务原子性
        self.tenants = PostgresTenantRepository(self._conn)
        self.sessions = PostgresSessionRepository(self._conn)
        self.tasks = PostgresTaskRepository(self._conn)
        self.runs = PostgresRunRepository(conn=self._conn)
        self.event_navigation = PostgresEventNavigationRepository(self._conn)
        self.event_chunks = PostgresEventChunkRepository(self._conn)
        self.events = PostgresAgentEventStore(self._conn, navigation=self.event_navigation)
        self.approvals = PostgresApprovalRepository(self._conn)
        self.artifacts = PostgresArtifactRepository(self._conn)
        self.usage = PostgresUsageRepository(self._conn)
        self.operations = PostgresOperationRepository(self._conn)
        self.executions = PostgresExecutionRepository(self._conn)
        self.outbox = PostgresOutboxRepository(self._conn)
        self.tools = PostgresToolRepository(self._conn)
        self.tool_auth = PostgresToolAuthorizationRepository(self._conn)
        self.authorization_snapshot = PostgresAuthorizationSnapshotRepository(self._conn)
        self.plugins = PostgresPluginRepository(self._conn)
        self.skills = PostgresSkillRepository(self._conn)
        self.subagents = PostgresSubAgentRepository(self._conn)
        self.memories = PostgresMemoryRepository(self._conn)
        self.credentials = PostgresCredentialRepository(self._conn)
        self.sandbox_audits = PostgresSandboxAuditRepository(self._conn)
        self.settings = PostgresSettingsRepository(self._conn)
        self.admin_queries = PostgresAdminQueryRepository(self._conn)
        return self

    async def lock_task_lease(
        self,
        *,
        task_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> bool:
        """在当前事务中锁住有效 lease 行，阻止接管直到事务结束。

        有效期由 SQL 内的 NOW() 判定，Worker 不传本地时钟。
        """
        row = await self._conn.fetchrow(
            _SQL_LEASE_LOCK,
            str(task_id),
            worker_id,
            fencing_token,
        )
        return row is not None

    async def lock_execution_lease(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> bool:
        """在当前事务中锁住有效 Execution lease 行，阻止接管直到事务结束。

        有效期由 SQL 内的 NOW() 判定，Worker 不传本地时钟。
        """
        row = await self._conn.fetchrow(
            _SQL_EXECUTION_LEASE_LOCK,
            str(execution_id),
            worker_id,
            fencing_token,
        )
        return row is not None

    async def commit(self) -> None:
        """提交当前事务。"""
        await self._conn.execute("COMMIT")

    async def rollback(self) -> None:
        """回滚当前事务。"""
        await self._conn.execute("ROLLBACK")

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            # An explicit commit ends the transaction; otherwise always roll
            # back before returning the connection to the pool.  This keeps
            # read-only or early-return paths from handing an active
            # transaction to asyncpg's pool reset hook.
            if self._conn.is_in_transaction():
                await self._conn.execute("ROLLBACK")
        finally:
            await self._acquired_pool.release(self._conn)

    async def _resolve_pool(self) -> asyncpg.Pool:
        """解析本次事务用的池:provider 支持同步返回与 awaitable(多库路由)。"""
        import inspect

        pool = self._pool_provider()
        if inspect.isawaitable(pool):
            pool = await pool
        self._acquired_pool = pool
        return pool
