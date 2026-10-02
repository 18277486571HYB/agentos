"""PostgresOperationRepository：基于 asyncpg 实现 OperationRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- save() 使用 INSERT ... ON CONFLICT DO UPDATE 保证幂等，
  但不覆盖 category / intent / created_at，确保意图字段不被改写。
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

from agentos.domain.operation import Operation, OperationStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("operation_select.sql")
_SQL_INSERT = _load_sql("operation_insert.sql")
_SQL_LIST_UNKNOWN = _load_sql("operation_list_unknown.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_operation(row: asyncpg.Record) -> Operation:
    raw_meta: Any = row["metadata"]
    meta: dict[str, Any] = json.loads(raw_meta) if isinstance(raw_meta, str) else (raw_meta or {})
    return Operation(
        operation_id=str(row["operation_id"]),
        tenant_id=str(row["tenant_id"]),
        category=str(row["category"]),
        intent=str(row["intent"]),
        status=OperationStatus(row["status"]),
        result_summary=row["result_summary"],
        metadata=meta,
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        resolved_at=_utc(row["resolved_at"]),
    )


class PostgresOperationRepository:
    """asyncpg 实现的 OperationRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, operation_id: str, tenant_id: str) -> Operation | None:
        row = await self._conn.fetchrow(_SQL_SELECT, operation_id, tenant_id)
        return _row_to_operation(row) if row else None

    async def save(self, operation: Operation) -> None:
        """新增或更新 Operation（幂等）。
        PENDING 时首次插入；终态更新 status / result_summary / resolved_at。
        意图字段（category / intent / created_at）永不被覆盖。
        """
        await self._conn.fetchrow(
            _SQL_INSERT,
            operation.operation_id,
            operation.tenant_id,
            operation.category,
            operation.intent,
            operation.status.value,
            operation.result_summary,
            json.dumps(operation.metadata, ensure_ascii=False),
            operation.created_at,
            operation.resolved_at,
        )

    async def list_unknown(self, *, limit: int = 50) -> list[Operation]:
        """返回处于 UNKNOWN 状态的 Operation 列表，供 Recovery Worker 核查。"""
        rows = await self._conn.fetch(_SQL_LIST_UNKNOWN, limit)
        return [_row_to_operation(r) for r in rows]
