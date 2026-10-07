"""Worker Lease：基于 PostgreSQL 的排他性执行租约与 Fencing 保护。

规则：
- PostgreSQL 是租约状态的权威来源，不信任内存中的租约状态。
- fencing_token 是单调递增的整数，执行任何写操作前必须校验当前租约仍有效。
- 超时的租约可被其他 Worker 接管；接管前必须递增 fencing_token。
- 续租失败时 Worker 必须立即停止执行，不得继续写入任何业务数据。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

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


class LeaseExpiredError(Exception):
    """续租时发现租约已被接管（fencing_token 不匹配）时抛出。Worker 必须立即停止。"""


class LeaseRepository:
    """基于 asyncpg Connection 的租约持久化操作。

    由 Worker 进程调用，不在 UnitOfWork 事务内（租约管理是独立的控制平面）。
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def acquire(
        self,
        *,
        task_id: uuid.UUID,
        worker_id: str,
        ttl_seconds: int = 60,
    ) -> Lease:
        """尝试获取租约；已被持有且未超时时抛出 LeaseConflictError。"""
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=ttl_seconds)
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_ACQUIRE,
                str(task_id),
                worker_id,
                now,
                expires_at,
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
        """续租；fencing_token 不匹配时（租约已被接管）抛出 LeaseExpiredError。"""
        expires_at = datetime.now(UTC) + timedelta(seconds=ttl_seconds)
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                _SQL_LEASE_RENEW,
                expires_at,
                str(task_id),
                worker_id,
                fencing_token,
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
        async with self._pool.acquire() as conn:
            await conn.execute(
                _SQL_LEASE_RELEASE,
                str(task_id),
                worker_id,
                fencing_token,
            )

    async def assert_current(self, lease: Lease) -> None:
        """确认 lease 仍是当前有效 token；失效后禁止继续业务写入。"""
        now = datetime.now(UTC)
        async with self._pool.acquire() as conn:
            current = await conn.fetchval(
                _SQL_LEASE_ASSERT,
                str(lease.task_id),
                lease.worker_id,
                lease.fencing_token,
                now,
            )
        if current is None:
            raise LeaseExpiredError(
                f"Task {lease.task_id} 的 fencing_token 已失效，Worker 必须停止写入"
            )

    async def get(self, task_id: uuid.UUID) -> Lease | None:
        """查询当前租约；不存在时返回 None。"""
        async with self._pool.acquire() as conn:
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
