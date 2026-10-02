"""PostgresUnitOfWork：基于 asyncpg 实现 UnitOfWork Port（事务边界）。

规则：
- 在 __aenter__ 时从 Pool 获取 Connection 并 BEGIN，所有 Repository 共享同一 Connection。
- commit() 和 rollback() 由用例层显式调用；__aexit__ 在异常时自动 rollback，正常退出不自动提交。
- 禁止在 Repository 中直接持有 Pool；所有 SQL 执行通过共享 Connection 保证原子性。
- 此类是步骤四唯一允许同时引用所有 Repository 实现的组合点。
"""

from __future__ import annotations

from types import TracebackType

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.plugin_repository import PostgresPluginRepository
from agentos.infrastructure.postgres.agent_repository import PostgresAgentRepository
from agentos.infrastructure.postgres.approval_repository import PostgresApprovalRepository
from agentos.infrastructure.postgres.artifact_repository import PostgresArtifactRepository
from agentos.infrastructure.postgres.event_store import PostgresEventStore
from agentos.infrastructure.postgres.operation_repository import PostgresOperationRepository
from agentos.infrastructure.postgres.outbox_repository import PostgresOutboxRepository
from agentos.infrastructure.postgres.run_repository import PostgresRunRepository
from agentos.infrastructure.postgres.session_repository import PostgresSessionRepository
from agentos.infrastructure.postgres.task_repository import PostgresTaskRepository
from agentos.infrastructure.postgres.tenant_repository import PostgresTenantRepository
from agentos.infrastructure.postgres.tool_repository import PostgresToolRepository
from agentos.infrastructure.postgres.usage_repository import PostgresUsageRepository


class PostgresUnitOfWork:
    """asyncpg 实现的 UnitOfWork。

    async with uow: 保证所有 Repository 操作在同一数据库事务内完成。
    正常路径：用例层显式调用 await uow.commit()；
    异常路径：__aexit__ 自动 rollback，Connection 归还 Pool。
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        # 以下属性在 __aenter__ 后可用
        self._conn: asyncpg.Connection  # type: ignore[type-arg]
        self.tenants: PostgresTenantRepository
        self.agents: PostgresAgentRepository
        self.sessions: PostgresSessionRepository
        self.tasks: PostgresTaskRepository
        self.runs: PostgresRunRepository
        self.events: PostgresEventStore
        self.approvals: PostgresApprovalRepository
        self.artifacts: PostgresArtifactRepository
        self.usage: PostgresUsageRepository
        self.operations: PostgresOperationRepository
        self.outbox: PostgresOutboxRepository
        self.tools: PostgresToolRepository

    async def __aenter__(self) -> PostgresUnitOfWork:
        self._conn = await self._pool.acquire()
        await self._conn.execute("BEGIN")
        # 所有 Repository 共享同一 Connection，保证事务原子性
        self.tenants = PostgresTenantRepository(self._conn)
        self.agents = PostgresAgentRepository(self._conn)
        self.sessions = PostgresSessionRepository(self._conn)
        self.tasks = PostgresTaskRepository(self._conn)
        self.runs = PostgresRunRepository(conn=self._conn)
        self.events = PostgresEventStore(self._conn)
        self.approvals = PostgresApprovalRepository(self._conn)
        self.artifacts = PostgresArtifactRepository(self._conn)
        self.usage = PostgresUsageRepository(self._conn)
        self.operations = PostgresOperationRepository(self._conn)
        self.outbox = PostgresOutboxRepository(self._conn)
        self.tools = PostgresToolRepository(self._conn)
        self.plugins = PostgresPluginRepository(self._conn)
        return self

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
            if exc_type is not None:
                # 异常时自动 rollback，确保连接状态干净后才归还 Pool
                await self._conn.execute("ROLLBACK")
        finally:
            await self._pool.release(self._conn)
