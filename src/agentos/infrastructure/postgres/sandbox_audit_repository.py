"""PostgresSandboxAuditRepository：基于 asyncpg 实现沙箱执行安全审计仓储。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.sandbox import SandboxExecutionAudit, SandboxRuntimeKind

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("sandbox_audit_insert.sql")
_SQL_LIST_BY_TENANT = _load_sql("sandbox_audit_list_by_tenant.sql")


def _utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_audit(row: asyncpg.Record) -> SandboxExecutionAudit:
    sid = row["session_id"]
    tid = row["task_id"]
    uid = row["user_id"]
    return SandboxExecutionAudit(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        user_id=str(uid) if uid is not None else None,
        session_id=uuid.UUID(str(sid)) if sid else None,
        task_id=uuid.UUID(str(tid)) if tid else None,
        execution_id=uuid.UUID(str(row["execution_id"])),
        runtime_kind=SandboxRuntimeKind(str(row["runtime_kind"])),
        credential_names=tuple(str(c) for c in (row["credential_names"] or ())),
        egress_hosts=tuple(str(h) for h in (row["egress_hosts"] or ())),
        attachment_count=int(row["attachment_count"]),
        redacted_count=int(row["redacted_count"]),
        exit_code=int(row["exit_code"]),
        timed_out=bool(row["timed_out"]),
        shredded=bool(row["shredded"]),
        duration_ms=int(row["duration_ms"]),
        created_at=_utc(row["created_at"]),
    )


class PostgresSandboxAuditRepository:
    """绑定当前事务连接的 SandboxAuditRepository 实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def record(self, audit: SandboxExecutionAudit) -> None:
        await self._conn.execute(
            _SQL_INSERT,
            audit.id,
            audit.tenant_id,
            audit.user_id,
            audit.session_id,
            audit.task_id,
            audit.execution_id,
            audit.runtime_kind.value,
            list(audit.credential_names),
            list(audit.egress_hosts),
            audit.attachment_count,
            audit.redacted_count,
            audit.exit_code,
            audit.timed_out,
            audit.shredded,
            audit.duration_ms,
            audit.created_at,
        )

    async def list_by_tenant(
        self, tenant_id: str, *, limit: int = 50, offset: int = 0
    ) -> list[SandboxExecutionAudit]:
        rows = await self._conn.fetch(
            _SQL_LIST_BY_TENANT,
            tenant_id,
            max(1, min(int(limit), 200)),
            max(0, int(offset)),
        )
        return [_row_to_audit(row) for row in rows]
