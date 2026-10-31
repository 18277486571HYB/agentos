"""PostgresApprovalRepository：基于 asyncpg 实现 ApprovalRepository Port。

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

from agentos.domain.approval import Approval, ApprovalStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("approval_select.sql")
_SQL_INSERT = _load_sql("approval_insert.sql")
_SQL_LIST_PENDING = _load_sql("approval_list_pending.sql")
_SQL_FIND_APPROVED = _load_sql("approval_find_approved.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_approval(row: asyncpg.Record) -> Approval:
    raw_meta: Any = row["metadata"]
    meta: dict[str, Any] = json.loads(raw_meta) if isinstance(raw_meta, str) else (raw_meta or {})
    step_id_raw = row["step_id"]
    return Approval(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        task_id=uuid.UUID(str(row["task_id"])),
        run_id=uuid.UUID(str(row["run_id"])),
        step_id=uuid.UUID(str(step_id_raw)) if step_id_raw else None,
        prompt=str(row["prompt"]),
        status=ApprovalStatus(row["status"]),
        expires_at=_utc(row["expires_at"]) or datetime.now(UTC),
        decided_by=row["decided_by"],
        decision_reason=row["decision_reason"],
        metadata=meta,
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
    )


class PostgresApprovalRepository:
    """asyncpg 实现的 ApprovalRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, approval_id: uuid.UUID, tenant_id: str) -> Approval | None:
        row = await self._conn.fetchrow(_SQL_SELECT, approval_id, tenant_id)
        return _row_to_approval(row) if row else None

    async def save(self, approval: Approval) -> None:
        """新增或更新 Approval（幂等）。"""
        await self._conn.fetchrow(
            _SQL_INSERT,
            approval.id,
            approval.tenant_id,
            approval.task_id,
            approval.run_id,
            approval.step_id,
            approval.prompt,
            approval.status.value,
            approval.expires_at,
            approval.decided_by,
            approval.decision_reason,
            json.dumps(approval.metadata, ensure_ascii=False),
            approval.created_at,
            approval.updated_at,
        )

    async def list_pending_by_task(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
    ) -> list[Approval]:
        rows = await self._conn.fetch(_SQL_LIST_PENDING, task_id, tenant_id)
        return [_row_to_approval(r) for r in rows]

    async def has_approved(self, *, tenant_id: str, task_id: uuid.UUID, tool_name: str) -> bool:
        """该 Task 上是否已有人批准过对这个工具的调用（且未过期）。"""
        row = await self._conn.fetchval(_SQL_FIND_APPROVED, task_id, tenant_id, tool_name)
        return row is not None
