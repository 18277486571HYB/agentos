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

from agentos.domain.task import Task, TaskStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("task_select.sql")
_SQL_INSERT = _load_sql("task_insert.sql")
_SQL_LIST_PENDING = _load_sql("task_list_pending.sql")
_SQL_LIST_BY_SESSION = _load_sql("task_list_by_session.sql")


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

    async def list_pending(self, *, limit: int = 20) -> list[Task]:
        """返回 PENDING 状态的 Task 列表，Worker 拾取用（跨租户）。"""
        rows = await self._conn.fetch(_SQL_LIST_PENDING, limit)
        return [_row_to_task(r) for r in rows]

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
