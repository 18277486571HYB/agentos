"""PostgresTaskRepository：基于 asyncpg 实现 TaskRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.task import RecoveryClaim, Task, TaskStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("task_select.sql")
_SQL_INSERT = _load_sql("task_insert.sql")
_SQL_SAVE_FENCED = _load_sql("task_save_fenced.sql")
_SQL_CLAIM_STALE_RECOVERY = _load_sql("task_claim_stale_recovery.sql")
_SQL_RECOVER_CLAIMED = _load_sql("task_recover_claimed.sql")
_SQL_LIST_PENDING = _load_sql("task_list_pending.sql")
_SQL_LIST_BY_SESSION = _load_sql("task_list_by_session.sql")
_SQL_COUNT_ACTIVE = _load_sql("task_count_active.sql")
_SQL_LIST_WAITING = _load_sql("task_list_waiting.sql")
_SQL_LIST_WAITING_EXECUTION = _load_sql("task_list_waiting_execution.sql")
_SQL_BUMP_GENERATION = _load_sql("task_bump_generation.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_task(row: asyncpg.Record) -> Task:
    raw_meta: Any = row["metadata"]
    meta: dict[str, Any] = json.loads(raw_meta) if isinstance(raw_meta, str) else (raw_meta or {})
    agent_run_id_raw = row["agent_run_id"]
    return Task(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        session_id=uuid.UUID(str(row["session_id"])),
        agent_run_id=uuid.UUID(str(agent_run_id_raw)) if agent_run_id_raw else None,
        status=TaskStatus(row["status"]),
        input_message=str(row["input_message"]),
        output_message=row["output_message"],
        error_message=row["error_message"],
        lease_id=row["lease_id"],
        metadata=meta,
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
        finished_at=_utc(row["finished_at"]),
    )


class PostgresTaskRepository:
    """asyncpg 实现的 TaskRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> Task | None:
        row = await self._conn.fetchrow(_SQL_SELECT, task_id, tenant_id)
        return _row_to_task(row) if row else None

    async def claim_stale_for_recovery(
        self,
        *,
        now: datetime,
        claim_until: datetime,
        limit: int = 50,
    ) -> list[RecoveryClaim]:
        """原子领取过期 Task，避免多个 RecoveryScanner 重复生成恢复消息。"""
        rows = await self._conn.fetch(_SQL_CLAIM_STALE_RECOVERY, now, claim_until, limit)
        return [
            RecoveryClaim(
                task_id=uuid.UUID(str(row["task_id"])),
                tenant_id=str(row["tenant_id"]),
                session_id=uuid.UUID(str(row["session_id"])),
                generation=int(row["generation"]),
            )
            for row in rows
        ]

    async def list_waiting_for_approval(self, *, limit: int = 100) -> list[RecoveryClaim]:
        """跨租户列举 WAITING 任务（审批兜底重投扫描；BYPASSRLS 通道）。"""
        rows = await self._conn.fetch(_SQL_LIST_WAITING, limit)
        return [
            RecoveryClaim(
                task_id=uuid.UUID(str(row["id"])),
                tenant_id=str(row["tenant_id"]),
                session_id=uuid.UUID(str(row["session_id"])),
                generation=int(row["recovery_generation"]),
            )
            for row in rows
        ]

    async def list_waiting_execution(
        self, *, before: datetime, limit: int = 100
    ) -> list[RecoveryClaim]:
        """跨租户列举等待 Execution 完成的任务（兜底扫描；BYPASSRLS 通道）。"""
        rows = await self._conn.fetch(_SQL_LIST_WAITING_EXECUTION, before, limit)
        return [
            RecoveryClaim(
                task_id=uuid.UUID(str(row["id"])),
                tenant_id=str(row["tenant_id"]),
                session_id=uuid.UUID(str(row["session_id"])),
                generation=int(row["recovery_generation"]),
            )
            for row in rows
        ]

    async def bump_generation_for_resume(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
    ) -> RecoveryClaim | None:
        """审批决策后 WAITING 任务代次 +1；CAS 失败（已不在等待）返回 None。"""
        row = await self._conn.fetchrow(_SQL_BUMP_GENERATION, task_id, tenant_id, datetime.now(UTC))
        if row is None:
            return None
        return RecoveryClaim(
            task_id=uuid.UUID(str(row["id"])),
            tenant_id=str(row["tenant_id"]),
            session_id=uuid.UUID(str(row["session_id"])),
            generation=int(row["recovery_generation"]),
        )

    async def recover_claimed(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
        generation: int,
    ) -> Task | None:
        """仅按 recovery_generation CAS 重置已领取的 Task。"""
        row = await self._conn.fetchrow(
            _SQL_RECOVER_CLAIMED,
            task_id,
            tenant_id,
            generation,
            datetime.now(UTC),
        )
        return _row_to_task(row) if row else None

    async def save(self, task: Task) -> None:
        """新增或更新 Task（幂等）。"""
        await self._conn.fetchrow(
            _SQL_INSERT,
            task.id,
            task.tenant_id,
            task.session_id,
            task.agent_run_id,
            task.status.value,
            task.input_message,
            task.output_message,
            task.error_message,
            task.lease_id,
            json.dumps(task.metadata, ensure_ascii=False),
            task.created_at,
            task.updated_at,
            task.finished_at,
        )

    async def save_fenced(
        self,
        task: Task,
        *,
        worker_id: str,
        fencing_token: int,
        expected_status: TaskStatus | None = None,
    ) -> bool:
        """仅在当前 Worker 持有有效 lease 时更新 Task，并锁住 lease 行。

        lease 有效性由 SQL 内的 NOW() 判定，Worker 不再传入本地时钟，
        避免 Worker 与 PostgreSQL 时钟偏差造成边界误判。
        """
        row = await self._conn.fetchrow(
            _SQL_SAVE_FENCED,
            str(task.id),
            task.tenant_id,
            task.agent_run_id,
            task.status.value,
            task.output_message,
            task.error_message,
            task.lease_id,
            json.dumps(task.metadata, ensure_ascii=False),
            task.updated_at,
            task.finished_at,
            worker_id,
            fencing_token,
            expected_status.value if expected_status is not None else None,
        )
        return row is not None

    async def list_pending(self, *, limit: int = 20) -> list[Task]:
        """返回 PENDING 状态的 Task 列表，Worker 拾取用（跨租户）。"""
        rows = await self._conn.fetch(_SQL_LIST_PENDING, limit)
        return [_row_to_task(r) for r in rows]

    async def count_active(self, tenant_id: str) -> int:
        """统计租户未结束的 Task 数（套餐在途任务上限判断用）。"""
        return int(await self._conn.fetchval(_SQL_COUNT_ACTIVE, tenant_id) or 0)

    async def list_by_session(
        self,
        session_id: uuid.UUID,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Task]:
        rows = await self._conn.fetch(_SQL_LIST_BY_SESSION, session_id, tenant_id, limit, offset)
        return [_row_to_task(r) for r in rows]
