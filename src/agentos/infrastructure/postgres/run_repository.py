"""PostgresRunRepository：基于 asyncpg 实现 RunRepository Port。

规则：
- 所有 SQL 必须从 sql/ 目录加载，禁止在 Python 代码中硬编码 SQL。
- 所有查询必须先校验 tenant_id，绝不跨租户读写。
- 不引入任何 ORM，仅使用 asyncpg 原生连接。
- 接受 pool（独立使用）或 conn（UnitOfWork 事务内使用），两者必须提供其一。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.application.run_repository import RunNotFoundError, RunRepository  # noqa: F401
from agentos.domain.run import AgentRun, AgentStep, RunStatus, StepStatus

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    """从 sql/ 目录加载 SQL 文件内容，启动时缓存，不在查询时重复读盘。"""
    return (_SQL_DIR / name).read_text(encoding="utf-8")


# 启动时加载，之后不再 I/O
_SQL_RUN_INSERT = _load_sql("run_insert.sql")
_SQL_RUN_SAVE = _load_sql("run_save.sql")
_SQL_RUN_SELECT = _load_sql("run_select.sql")
_SQL_RUN_SELECT_OPEN_BY_TASK = _load_sql("run_select_open_by_task.sql")
_SQL_RUN_UPDATE_STATUS = _load_sql("run_update_status.sql")
_SQL_STEP_INSERT = _load_sql("step_insert.sql")
_SQL_STEP_SAVE = _load_sql("step_save.sql")
_SQL_STEP_LIST = _load_sql("step_list.sql")


def _row_to_run(row: asyncpg.Record) -> AgentRun:
    """将数据库行映射为领域实体，保持时区一致（UTC）。"""
    raw_meta: Any = row["metadata"]
    if isinstance(raw_meta, str):
        meta: dict[str, Any] = json.loads(raw_meta)
    elif isinstance(raw_meta, dict):
        meta = raw_meta
    else:
        meta = {}

    def _utc(dt: datetime | None) -> datetime | None:
        if dt is None:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt

    return AgentRun(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        agent_id=str(row["agent_id"]),
        status=RunStatus(row["status"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
        finished_at=_utc(row["finished_at"]),
        metadata=meta,
    )


def _row_to_step(row: asyncpg.Record) -> AgentStep:
    """将数据库行映射为步骤领域实体。"""

    def _utc(dt: datetime | None) -> datetime | None:
        if dt is None:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt

    return AgentStep(
        id=uuid.UUID(str(row["id"])),
        run_id=uuid.UUID(str(row["run_id"])),
        tenant_id=str(row["tenant_id"]),
        step_index=int(row["step_index"]),
        status=StepStatus(row["status"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        finished_at=_utc(row["finished_at"]),
        input_data=row["input_data"],
        output_data=row["output_data"],
        error_message=row["error_message"],
    )


class PostgresRunRepository:
    """asyncpg 连接池实现的 RunRepository，满足多租户隔离要求。

    接受 asyncpg.Pool（独立使用）或 asyncpg.Connection（在 UnitOfWork 事务内使用）。
    传入 conn 时，调用方负责事务生命周期；传入 pool 时，每个方法自行获取连接。
    """

    def __init__(
        self,
        pool: asyncpg.Pool | None = None,
        conn: asyncpg.Connection | None = None,  # type: ignore[type-arg]
    ) -> None:
        if pool is None and conn is None:
            raise ValueError("PostgresRunRepository 必须提供 pool 或 conn 之一")
        self._pool = pool
        self._conn = conn

    async def _acquire(self) -> Any:
        """返回可用的数据库连接（pool 模式返回异步上下文管理器，conn 模式返回空 CM）。"""
        # 由调用方通过 _exec / _fetch 等辅助方法使用，不直接暴露
        return self._conn if self._conn is not None else None

    async def _fetchrow(self, sql: str, *args: Any) -> Any:
        if self._conn is not None:
            return await self._conn.fetchrow(sql, *args)
        assert self._pool is not None, "pool 模式下 _pool 不应为 None"
        from agentos.infrastructure.postgres.tenant_session import tenant_transaction

        async with self._pool.acquire() as c:
            async with tenant_transaction(c):
                return await c.fetchrow(sql, *args)

    async def _fetch(self, sql: str, *args: Any) -> Any:
        if self._conn is not None:
            return await self._conn.fetch(sql, *args)
        assert self._pool is not None, "pool 模式下 _pool 不应为 None"
        from agentos.infrastructure.postgres.tenant_session import tenant_transaction

        async with self._pool.acquire() as c:
            async with tenant_transaction(c):
                return await c.fetch(sql, *args)

    async def create_run(self, run: AgentRun) -> AgentRun:
        """持久化新 AgentRun 并返回带服务端时间戳的实体。"""
        row = await self._fetchrow(
            _SQL_RUN_INSERT,
            run.id,
            run.tenant_id,
            run.agent_id,
            run.status.value,
            json.dumps(run.metadata, ensure_ascii=False),
            run.created_at,
            run.updated_at,
        )
        return _row_to_run(row)

    async def save_run(self, run: AgentRun) -> None:
        """新增或更新 AgentRun，供 Worker 运行时幂等保存。"""
        row = await self._fetchrow(
            _SQL_RUN_SAVE,
            run.id,
            run.tenant_id,
            run.agent_id,
            run.status.value,
            json.dumps(run.metadata, ensure_ascii=False),
            run.created_at,
            run.updated_at,
            run.finished_at,
        )
        if row is None:
            raise RunNotFoundError(run.tenant_id, run.id)

    async def get_run(self, *, tenant_id: str, run_id: uuid.UUID) -> AgentRun | None:
        """按租户和 ID 查询；不存在时返回 None。"""
        row = await self._fetchrow(_SQL_RUN_SELECT, tenant_id, run_id)
        return _row_to_run(row) if row else None

    async def find_open_by_task(self, *, tenant_id: str, task_id: str) -> AgentRun | None:
        """返回 Task 下尚未终态的 Run；恢复续跑时复用它。"""
        row = await self._fetchrow(_SQL_RUN_SELECT_OPEN_BY_TASK, tenant_id, task_id)
        return _row_to_run(row) if row else None

    async def update_run_status(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
        status: RunStatus,
    ) -> AgentRun:
        """更新运行状态；不存在时抛出 RunNotFoundError。"""
        from agentos.domain.run import _TERMINAL_RUN_STATUSES

        finished_at: datetime | None = (
            datetime.now(UTC) if status in _TERMINAL_RUN_STATUSES else None
        )
        row = await self._fetchrow(
            _SQL_RUN_UPDATE_STATUS,
            status.value,
            datetime.now(UTC),
            finished_at,
            tenant_id,
            run_id,
        )
        if row is None:
            raise RunNotFoundError(tenant_id, run_id)
        return _row_to_run(row)

    async def create_step(self, step: AgentStep) -> AgentStep:
        """持久化新 AgentStep 并返回带服务端时间戳的实体。"""
        row = await self._fetchrow(
            _SQL_STEP_INSERT,
            step.id,
            step.run_id,
            step.tenant_id,
            step.step_index,
            step.status.value,
            step.created_at,
            step.input_data,
        )
        return _row_to_step(row)

    async def save_step(self, step: AgentStep) -> None:
        """新增或更新 AgentStep，供 Worker 运行时幂等保存。"""
        row = await self._fetchrow(
            _SQL_STEP_SAVE,
            step.id,
            step.run_id,
            step.tenant_id,
            step.step_index,
            step.status.value,
            step.created_at,
            step.finished_at,
            step.input_data,
            step.output_data,
            step.error_message,
        )
        if row is None:
            raise ValueError(f"AgentStep tenant mismatch: tenant={step.tenant_id} step={step.id}")

    async def list_steps(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
    ) -> list[AgentStep]:
        """返回某次运行下所有步骤，按 step_index 升序排列。"""
        rows = await self._fetch(_SQL_STEP_LIST, tenant_id, run_id)
        return [_row_to_step(r) for r in rows]
