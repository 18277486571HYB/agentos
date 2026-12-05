"""Worker Lease：基于 PostgreSQL 的排他性执行租约与 Fencing 保护。

规则：
- PostgreSQL 是租约状态的权威来源，不信任内存中的租约状态。
- fencing_token 是单调递增的整数，执行任何写操作前必须校验当前租约仍有效。
- 超时的租约可被其他 Worker 接管；接管前必须递增 fencing_token。
- 到期即失去执行权：过期租约不能被原 Worker 续活（renew SQL 要求
  expires_at > NOW()），否则 RecoveryScanner 重投后新执行者拿不到租约。
- 续租失败时 Worker 必须立即停止执行，不得继续写入任何业务数据。
- 所有过期判定与 TTL 计算统一用数据库 NOW()，Worker 不传本地时钟，
  避免 Worker 与 PostgreSQL 时钟偏差造成边界误判。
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


_SQL_LEASE_ACQUIRE = _load_sql("lease_acquire.sql")
_SQL_LEASE_RENEW = _load_sql("lease_renew.sql")
_SQL_LEASE_RELEASE = _load_sql("lease_release.sql")
_SQL_LEASE_GET = _load_sql("lease_get.sql")
_SQL_LEASE_ASSERT = _load_sql("lease_assert_current.sql")


@dataclass(frozen=True, slots=True)
class Lease:
    """Worker 持有的排他性执行租约快照。

    fencing_token 在每次接管时递增，写操作前需验证当前 DB 中的 token 与此值一致。
    expires_at 到期后租约可被其他 Worker 接管。
    """

    task_id: uuid.UUID
    worker_id: str
    fencing_token: int
    acquired_at: datetime
    expires_at: datetime

    @property
    def is_expired(self) -> bool:
        return datetime.now(UTC) >= self.expires_at


class LeaseConflictError(Exception):
    """尝试获取已被其他 Worker 持有且未超时的租约时抛出。"""


class LeaseExpiredError(ExecutionLeaseLostError):
    """续租时发现租约已被接管（fencing_token 不匹配）时抛出。Worker 必须立即停止。"""


class LeaseRepository:
    """基于 asyncpg Connection 的租约持久化操作。

    由 Worker 进程调用，不在 UnitOfWork 事务内（租约管理是独立的控制平面）。

    多库部署:池来源可为 provider(按当前租户上下文路由到租户库)。租约调用
    全部发生在 handler 的 tenant_scope 内,因此 provider 能解析到正确库;
    单库模式 provider 恒返回主池,行为不变。
    """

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
        task_id: uuid.UUID,
        worker_id: str,
        ttl_seconds: int = 60,
    ) -> Lease:
        """尝试获取租约；已被持有且未超时时抛出 LeaseConflictError。

        过期时间由数据库 NOW() 计算，避免 Worker 与 PostgreSQL 时钟偏差。
        """
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_ACQUIRE,
                str(task_id),
                worker_id,
                ttl_seconds,
            )
        if row is None:
            raise LeaseConflictError(f"Task {task_id} 的租约已被其他 Worker 持有，无法获取")
        return Lease(
            task_id=task_id,
            worker_id=str(row["worker_id"]),
            fencing_token=int(row["fencing_token"]),
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )

    async def renew(
        self,
        *,
        task_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
        ttl_seconds: int = 60,
    ) -> Lease:
        """续租；fencing_token 不匹配或租约已过期时抛出 LeaseExpiredError。

        过期即失去执行权：SQL 额外要求 expires_at > NOW()，原 Worker 不能把
        已失效的租约续活（否则 RecoveryScanner 重投后新执行者拿不到租约，
        任务会永久卡在 pending）。过期时间同样由数据库 NOW() 计算。
        """
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_RENEW,
                str(task_id),
                worker_id,
                fencing_token,
                ttl_seconds,
            )
        if row is None:
            raise LeaseExpiredError(
                f"Task {task_id} 的租约续租失败：fencing_token 不匹配或租约已被接管，"
                "Worker 必须立即停止执行"
            )
        return Lease(
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=fencing_token,
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )

    async def release(self, *, task_id: uuid.UUID, worker_id: str, fencing_token: int) -> None:
        """释放租约；fencing_token 不匹配时静默忽略（已被接管，无需操作）。"""
        pool = await self._pool()
        async with pool.acquire() as conn:
            await conn.execute(
                _SQL_LEASE_RELEASE,
                str(task_id),
                worker_id,
                fencing_token,
            )

    async def assert_current(self, lease: Lease) -> None:
        """确认 lease 仍是当前有效 token；失效后禁止继续业务写入。

        有效期判定由数据库 NOW() 完成，Worker 不传本地时钟。
        """
        pool = await self._pool()
        async with pool.acquire() as conn:
            current = await conn.fetchval(
                _SQL_LEASE_ASSERT,
                str(lease.task_id),
                lease.worker_id,
                lease.fencing_token,
            )
        if current is None:
            raise LeaseExpiredError(
                f"Task {lease.task_id} 的 fencing_token 已失效，Worker 必须停止写入"
            )

    async def get(self, task_id: uuid.UUID) -> Lease | None:
        """查询当前租约；不存在时返回 None。"""
        pool = await self._pool()
        async with pool.acquire() as conn:
            row = await conn.fetchrow(_SQL_LEASE_GET, str(task_id))
        if row is None:
            return None
        return Lease(
            task_id=task_id,
            worker_id=str(row["worker_id"]),
            fencing_token=int(row["fencing_token"]),
            acquired_at=_utc(row["acquired_at"]),
            expires_at=_utc(row["expires_at"]),
        )


def _utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt
