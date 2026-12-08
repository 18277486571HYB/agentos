"""PostgresExecutionRepository：基于 asyncpg 实现 ExecutionRepository Port。

规则与既有仓储一致：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 代码中硬编码 SQL。
- 查询限定本租户，与 RLS 策略同口径（fail-closed）。
- 接受 conn（UnitOfWork 事务内使用）。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.execution import Execution, ExecutionMode, ExecutionStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load("execution_insert.sql")
_SQL_GET = _load("execution_get.sql")
_SQL_GET_BY_TOOL_CALL = _load("execution_get_by_tool_call.sql")
_SQL_UPDATE_STATUS = _load("execution_update_status.sql")
_SQL_UPDATE_STATUS_IF_LEASE_EXPIRED = _load("execution_update_status_if_lease_expired.sql")
_SQL_UPDATE_STATUS_FENCED = _load("execution_update_status_fenced.sql")
_SQL_CLAIM_QUEUED = _load("execution_claim_queued.sql")
_SQL_REQUEUE_STALE = _load("execution_requeue_stale.sql")
_SQL_REQUEUE_BY_ID = _load("execution_requeue_by_id.sql")
_SQL_LIST_BY_TASK = _load("execution_list_by_task.sql")
_SQL_LIST_PENDING_BY_TASK = _load("execution_list_pending_by_task.sql")
_SQL_LIST_STALE_RUNNING = _load("execution_list_stale_running.sql")
_SQL_HEARTBEAT = _load("execution_heartbeat.sql")


def _jsonb(value: dict[str, Any] | None) -> str | None:
    return json.dumps(value, ensure_ascii=False) if value is not None else None


def _aware(value: Any) -> Any:
    if hasattr(value, "tzinfo") and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def _row_to_execution(row: asyncpg.Record) -> Execution:
    return Execution(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        user_id=row.get("user_id"),
        task_id=uuid.UUID(str(row["task_id"])),
        run_id=uuid.UUID(str(row["run_id"])) if row.get("run_id") else None,
        step_id=row.get("step_id"),
        tool_call_id=str(row["tool_call_id"]),
        operation_id=str(row["operation_id"]),
        tool_name=str(row["tool_name"]),
        mode=ExecutionMode(str(row["mode"])),
        status=ExecutionStatus(str(row["status"])),
        worker_id=row.get("worker_id"),
        fencing_token=int(row.get("fencing_token") or 0),
        attempt=int(row.get("attempt") or 0),
        max_attempts=int(row.get("max_attempts") or 3),
        timeout_seconds=row.get("timeout_seconds"),
        idempotency_key=str(row["idempotency_key"]),
        external_ref=row.get("external_ref"),
        result_ref=row.get("result_ref"),
        result=_json_field(row.get("result")),
        progress=_json_field(row.get("progress")) or {},
        error=row.get("error"),
        created_at=_aware(row["created_at"]),
        started_at=_aware(row["started_at"]) if row.get("started_at") else None,
        heartbeat_at=_aware(row["heartbeat_at"]) if row.get("heartbeat_at") else None,
        finished_at=_aware(row["finished_at"]) if row.get("finished_at") else None,
    )


def _json_field(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if isinstance(value, str):
        return dict(json.loads(value))
    return dict(value)


class PostgresExecutionRepository:
    """Execution 执行记录的 Postgres 实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def insert(self, execution: Execution) -> bool:
        row = await self._conn.fetchrow(
            _SQL_INSERT,
            str(execution.id),
            execution.tenant_id,
            execution.user_id,
            str(execution.task_id),
            str(execution.run_id) if execution.run_id else None,
            execution.step_id,
            execution.tool_call_id,
            execution.operation_id,
            execution.tool_name,
            execution.mode.value,
            execution.status.value,
            execution.max_attempts,
            execution.timeout_seconds,
            execution.idempotency_key,
            _jsonb(execution.progress),
            execution.created_at,
            None,  # operation_id_override：调用方派生时由 insert_with_operation_id 使用
        )
        return row is not None

    async def insert_with_operation_id(self, execution: Execution, operation_id: str) -> bool:
        """插入执行记录并把 operation_id 覆写为调用方派生的稳定值。

        Loop 预检已建账本（exec-{task_id}-{tool_call_id}）时使用：
        Execution 与 Operation 一一对应，不再生成第二条随机账本。
        """
        row = await self._conn.fetchrow(
            _SQL_INSERT,
            str(execution.id),
            execution.tenant_id,
            execution.user_id,
            str(execution.task_id),
            str(execution.run_id) if execution.run_id else None,
            execution.step_id,
            execution.tool_call_id,
            execution.operation_id,
            execution.tool_name,
            execution.mode.value,
            execution.status.value,
            execution.max_attempts,
            execution.timeout_seconds,
            execution.idempotency_key,
            _jsonb(execution.progress),
            execution.created_at,
            operation_id,
        )
        return row is not None

    async def get(self, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        row = await self._conn.fetchrow(_SQL_GET, str(execution_id), tenant_id)
        return _row_to_execution(row) if row else None

    async def get_by_tool_call(
        self, *, tenant_id: str, task_id: uuid.UUID, tool_call_id: str
    ) -> Execution | None:
        row = await self._conn.fetchrow(
            _SQL_GET_BY_TOOL_CALL, tenant_id, str(task_id), tool_call_id
        )
        return _row_to_execution(row) if row else None

    async def save_status(self, execution: Execution) -> bool:
        row = await self._conn.fetchrow(
            _SQL_UPDATE_STATUS,
            str(execution.id),
            execution.tenant_id,
            execution.status.value,
            execution.worker_id,
            execution.error,
            _jsonb(execution.result),
            execution.result_ref,
            execution.external_ref,
            execution.started_at,
            execution.heartbeat_at,
            execution.finished_at,
            execution.attempt,
            None,  # expected_status 由调用方通过 save_status_cas 传递
        )
        return row is not None

    async def save_status_cas(
        self, execution: Execution, *, expected_status: ExecutionStatus
    ) -> bool:
        """带预期状态的 CAS 更新（inline 同步路径）。"""
        row = await self._conn.fetchrow(
            _SQL_UPDATE_STATUS,
            str(execution.id),
            execution.tenant_id,
            execution.status.value,
            execution.worker_id,
            execution.error,
            _jsonb(execution.result),
            execution.result_ref,
            execution.external_ref,
            execution.started_at,
            execution.heartbeat_at,
            execution.finished_at,
            execution.attempt,
            expected_status.value,
        )
        return row is not None

    async def save_status_if_lease_expired(
        self, execution: Execution, *, expected_status: ExecutionStatus
    ) -> bool:
        """仅当 Execution Lease 已缺失或过期时按预期状态 CAS 更新（Recovery 收敛专用）。"""
        row = await self._conn.fetchrow(
            _SQL_UPDATE_STATUS_IF_LEASE_EXPIRED,
            str(execution.id),
            execution.tenant_id,
            execution.status.value,
            execution.worker_id,
            execution.error,
            _jsonb(execution.result),
            execution.result_ref,
            execution.external_ref,
            execution.started_at,
            execution.heartbeat_at,
            execution.finished_at,
            execution.attempt,
            expected_status.value,
            datetime.now(UTC),
        )
        return row is not None

    async def save_status_fenced(
        self,
        execution: Execution,
        *,
        worker_id: str,
        fencing_token: int,
        expected_status: ExecutionStatus | None = None,
    ) -> bool:
        row = await self._conn.fetchrow(
            _SQL_UPDATE_STATUS_FENCED,
            str(execution.id),
            execution.tenant_id,
            execution.status.value,
            worker_id,
            execution.error,
            _jsonb(execution.result),
            execution.result_ref,
            execution.external_ref,
            execution.started_at,
            execution.heartbeat_at,
            execution.finished_at,
            fencing_token,
            expected_status.value if expected_status else None,
            execution.attempt,
        )
        return row is not None

    async def claim_queued(
        self, *, worker_id: str, fencing_token: int, limit: int
    ) -> list[Execution]:
        now = datetime.now(UTC)
        rows = await self._conn.fetch(_SQL_CLAIM_QUEUED, worker_id, fencing_token, limit, now)
        return [_row_to_execution(row) for row in rows]

    async def requeue_stale(self, *, limit: int) -> list[Execution]:
        rows = await self._conn.fetch(_SQL_REQUEUE_STALE, limit)
        return [_row_to_execution(row) for row in rows]

    async def requeue_by_id(self, *, execution_id: uuid.UUID, tenant_id: str) -> Execution | None:
        """按精确 id 原子重排队一条过期执行；未命中（已被处理/attempt 用尽）返回 None。

        SQL 侧同时校验 RUNNING、attempt 上限与 lease 过期；attempt 由 SQL 递增。
        """
        row = await self._conn.fetchrow(
            _SQL_REQUEUE_BY_ID,
            str(execution_id),
            tenant_id,
            datetime.now(UTC),
        )
        return _row_to_execution(row) if row else None

    async def list_by_task(self, tenant_id: str, task_id: uuid.UUID) -> list[Execution]:
        rows = await self._conn.fetch(_SQL_LIST_BY_TASK, tenant_id, str(task_id))
        return [_row_to_execution(row) for row in rows]

    async def list_pending_by_task(self, tenant_id: str, task_id: uuid.UUID) -> list[Execution]:
        rows = await self._conn.fetch(_SQL_LIST_PENDING_BY_TASK, tenant_id, str(task_id))
        return [_row_to_execution(row) for row in rows]

    async def list_stale_running(self, *, before: datetime, limit: int) -> list[Execution]:
        rows = await self._conn.fetch(_SQL_LIST_STALE_RUNNING, before, limit)
        return [_row_to_execution(row) for row in rows]

    async def heartbeat(self, execution_id: uuid.UUID, tenant_id: str) -> None:
        await self._conn.execute(_SQL_HEARTBEAT, str(execution_id), tenant_id)
