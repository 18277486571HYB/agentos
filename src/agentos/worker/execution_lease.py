"""ExecutionLeaseRepository：基于 PostgreSQL 的 Execution 执行租约操作。

与 worker/lease.py（Task Lease）模式一致但完全独立：
- 独立表 execution_leases，独立 fencing_token，保护工具执行的生命周期。
- PostgreSQL 是租约状态的权威来源；过期判定统一用数据库 NOW()。
- 到期即失去执行权：过期租约不能被原 Worker 续活。
- fencing_token 在每次接管时递增，旧 Worker 迟到写入被拒绝。

由 Execution Worker 进程调用，不在 UnitOfWork 事务内（租约管理是独立控制面）。
多库部署：池来源可为 provider（按当前租户上下文路由到租户库）。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.errors import ExecutionLeaseLostError

LOGGER = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parent.parent / "infrastructure" / "postgres" / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_LEASE_ACQUIRE = _load_sql("execution_lease_acquire.sql")
_SQL_LEASE_RENEW = _load_sql("execution_lease_renew.sql")
_SQL_LEASE_RELEASE = _load_sql("execution_lease_release.sql")
_SQL_LEASE_GET = _load_sql("execution_lease_get.sql")
_SQL_LEASE_ASSERT = _load_sql("execution_lease_assert_current.sql")


@dataclass(frozen=True, slots=True)
class ExecutionLeaseSnapshot:
    """Worker 持有的 Execution 租约快照。"""

    execution_id: uuid.UUID
    worker_id: str
    fencing_token: int
    acquired_at: datetime
    expires_at: datetime


class ExecutionLeaseConflictError(Exception):
    """尝试获取已被其他 Worker 持有且未超时的 Execution 租约时抛出。"""


class ExecutionLeaseRepository:
    """基于 asyncpg Pool 的 Execution 租约持久化操作。"""

    def __init__(
        self,
        pool: asyncpg.Pool | Callable[[], Awaitable[asyncpg.Pool]],
    ) -> None:
        if callable(pool):
            self._pool_provider: Callable[[], Awaitable[asyncpg.Pool]] = pool
        else:
            fixed = pool

            async def _fixed() -> asyncpg.Pool:
                return fixed

            self._pool_provider = _fixed

    async def _pool(self) -> asyncpg.Pool:
        return await self._pool_provider()

    async def acquire(
        self,
        *,
        execution_id: uuid.UUID,
        tenant_id: str,
        worker_id: str,
        ttl_seconds: int = 60,
    ) -> ExecutionLeaseSnapshot:
        """获取租约；已被持有且未超时时抛出 ExecutionLeaseConflictError。

        tenant_id 写入租约行（RLS 同口径）；过期时间由数据库 NOW() 计算。
        """
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_ACQUIRE,
                str(execution_id),
                tenant_id,
                worker_id,
                ttl_seconds,
            )
        if row is None:
            raise ExecutionLeaseConflictError(
                f"Execution {execution_id} 的租约已被其他 Worker 持有，无法获取"
            )
        return ExecutionLeaseSnapshot(
            execution_id=execution_id,
            worker_id=str(row["worker_id"]),
            fencing_token=int(row["fencing_token"]),
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )

    async def renew(
        self,
        *,
        execution_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
        ttl_seconds: int = 60,
    ) -> ExecutionLeaseSnapshot:
        """续租；token 不匹配或已过期时抛出 ExecutionLeaseLostError。

        过期即失去执行权：原 Worker 不能把已失效的租约续活。
        """
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_RENEW,
                str(execution_id),
                worker_id,
                fencing_token,
                ttl_seconds,
            )
        if row is None:
            raise ExecutionLeaseLostError(
                f"Execution {execution_id} 的租约续租失败：token 不匹配或已被接管，"
                "Worker 必须立即停止执行"
            )
        return ExecutionLeaseSnapshot(
            execution_id=execution_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )

    async def release(self, *, execution_id: uuid.UUID, worker_id: str, fencing_token: int) -> None:
        """释放租约；token 不匹配时静默忽略（已被接管，无需操作）。"""
        pool = await self._pool()
        async with pool.acquire() as conn:
            await conn.execute(
                _SQL_LEASE_RELEASE,
                str(execution_id),
                worker_id,
                fencing_token,
            )

    async def assert_current(self, lease: ExecutionLeaseSnapshot) -> None:
        """确认 lease 仍是当前有效 token；失效后禁止继续业务写入。"""
        pool = await self._pool()
        async with pool.acquire() as conn:
            current = await conn.fetchval(
                _SQL_LEASE_ASSERT,
                str(lease.execution_id),
                lease.worker_id,
                lease.fencing_token,
            )
        if current is None:
            raise ExecutionLeaseLostError(
                f"Execution {lease.execution_id} 的 fencing_token 已失效，Worker 必须停止写入"
            )

    async def get(self, execution_id: uuid.UUID) -> ExecutionLeaseSnapshot | None:
        """查询当前租约；不存在时返回 None。"""
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(_SQL_LEASE_GET, str(execution_id))
        if row is None:
            return None
        return ExecutionLeaseSnapshot(
            execution_id=execution_id,
            worker_id=str(row["worker_id"]),
            fencing_token=int(row["fencing_token"]),
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )


def _utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt
