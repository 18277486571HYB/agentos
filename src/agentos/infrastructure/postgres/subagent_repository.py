"""PostgresSubAgentRepository：基于 asyncpg 实现 Sub-Agent 委派链路与调用树仓储。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中拼接 SQL。
- 依赖当前 UnitOfWork 事务连接与 RLS 变量 app.tenant_id。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.subagent import (
    SessionUsageTotals,
    SubAgentContextMode,
    SubAgentDelegation,
    SubAgentMode,
    SubAgentModelTier,
    SubAgentStatus,
    SubAgentWaitMode,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("subagent_insert.sql")
_SQL_GET_BY_PARENT_TOOL_CALL = _load_sql("subagent_get_by_parent_tool_call.sql")
_SQL_GET_BY_CHILD_TASK = _load_sql("subagent_get_by_child_task.sql")
_SQL_GET_BY_CHILD_SESSION = _load_sql("subagent_get_by_child_session.sql")
_SQL_LIST_BY_PARENT_SESSION = _load_sql("subagent_list_by_parent_session.sql")
_SQL_LIST_AWAITING_BY_PARENT_TASK = _load_sql("subagent_list_awaiting_by_parent_task.sql")
_SQL_LIST_RUNNING_BY_PARENT_TASK = _load_sql("subagent_list_running_by_parent_task.sql")
_SQL_COUNT_BY_PARENT_TASK = _load_sql("subagent_count_by_parent_task.sql")
_SQL_LIST_BY_ROOT_TASK = _load_sql("subagent_list_by_root_task.sql")
_SQL_MARK_AWAITING = _load_sql("subagent_mark_awaiting.sql")
_SQL_CLEAR_WAIT_GROUP = _load_sql("subagent_clear_wait_group.sql")
_SQL_UPDATE_TERMINAL_BY_CHILD_TASK = _load_sql("subagent_update_terminal_by_child_task.sql")
_SQL_UPDATE_NEW_TURN = _load_sql("subagent_update_new_turn.sql")
_SQL_SUM_USAGE_BY_SESSIONS = _load_sql("subagent_sum_usage_by_sessions.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_delegation(row: asyncpg.Record) -> SubAgentDelegation:
    return SubAgentDelegation(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        root_task_id=uuid.UUID(str(row["root_task_id"])),
        root_session_id=uuid.UUID(str(row["root_session_id"])),
        parent_task_id=uuid.UUID(str(row["parent_task_id"])),
        parent_session_id=uuid.UUID(str(row["parent_session_id"])),
        parent_tool_call_id=str(row["parent_tool_call_id"]),
        child_session_id=uuid.UUID(str(row["child_session_id"])),
        child_task_id=uuid.UUID(str(row["child_task_id"])),
        mode=SubAgentMode(str(row["mode"])),
        context_mode=SubAgentContextMode(str(row["context_mode"])),
        role=str(row["role"]),
        prompt=str(row["prompt"]),
        model_tier=SubAgentModelTier(str(row["model_tier"])),
        resolved_model=str(row["resolved_model"]),
        spawn_depth=int(row["spawn_depth"]),
        status=SubAgentStatus(str(row["status"])),
        awaiting_parent=bool(row["awaiting_parent"]),
        wait_mode=SubAgentWaitMode(str(row["wait_mode"])),
        wait_group_id=str(row["wait_group_id"]) if row["wait_group_id"] is not None else None,
        result_summary=str(row["result_summary"]) if row["result_summary"] is not None else None,
        turn_count=int(row["turn_count"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
        finished_at=_utc(row["finished_at"]),
    )


class PostgresSubAgentRepository:
    """绑定当前 asyncpg 事务连接的 Sub-Agent 仓储实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def save(self, delegation: SubAgentDelegation) -> SubAgentDelegation:
        """写入 Sub-Agent 委派记录；如幂等键已存在则读取已有行返回。"""
        row = await self._conn.fetchrow(
            _SQL_INSERT,
            delegation.id,
            delegation.tenant_id,
            delegation.root_task_id,
            delegation.root_session_id,
            delegation.parent_task_id,
            delegation.parent_session_id,
            delegation.parent_tool_call_id,
            delegation.child_session_id,
            delegation.child_task_id,
            delegation.mode.value,
            delegation.context_mode.value,
            delegation.role,
            delegation.prompt,
            delegation.model_tier.value,
            delegation.resolved_model,
            delegation.spawn_depth,
            delegation.status.value,
            delegation.awaiting_parent,
            delegation.wait_mode.value,
            delegation.wait_group_id,
            delegation.result_summary,
            delegation.turn_count,
            delegation.created_at,
            delegation.updated_at,
            delegation.finished_at,
        )
        if row is not None:
            return _row_to_delegation(row)
        existing = await self.get_by_parent_tool_call(
            delegation.tenant_id,
            delegation.parent_task_id,
            delegation.parent_tool_call_id,
        )
        assert existing is not None
        return existing

    async def get_by_parent_tool_call(
        self, tenant_id: str, parent_task_id: uuid.UUID, parent_tool_call_id: str
    ) -> SubAgentDelegation | None:
        row = await self._conn.fetchrow(
            _SQL_GET_BY_PARENT_TOOL_CALL, tenant_id, parent_task_id, parent_tool_call_id
        )
        return _row_to_delegation(row) if row is not None else None

    async def get_by_child_task(
        self, tenant_id: str, child_task_id: uuid.UUID
    ) -> SubAgentDelegation | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_CHILD_TASK, tenant_id, child_task_id)
        return _row_to_delegation(row) if row is not None else None

    async def get_by_child_session(
        self, tenant_id: str, parent_session_id: uuid.UUID, child_session_id: uuid.UUID
    ) -> SubAgentDelegation | None:
        row = await self._conn.fetchrow(
            _SQL_GET_BY_CHILD_SESSION, tenant_id, parent_session_id, child_session_id
        )
        return _row_to_delegation(row) if row is not None else None

    async def list_by_parent_session(
        self, tenant_id: str, parent_session_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        rows = await self._conn.fetch(_SQL_LIST_BY_PARENT_SESSION, tenant_id, parent_session_id)
        return [_row_to_delegation(r) for r in rows]

    async def list_awaiting_by_parent_task(
        self, tenant_id: str, parent_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        rows = await self._conn.fetch(_SQL_LIST_AWAITING_BY_PARENT_TASK, tenant_id, parent_task_id)
        return [_row_to_delegation(r) for r in rows]

    async def list_running_by_parent_task(
        self, tenant_id: str, parent_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        rows = await self._conn.fetch(_SQL_LIST_RUNNING_BY_PARENT_TASK, tenant_id, parent_task_id)
        return [_row_to_delegation(r) for r in rows]

    async def count_by_parent_task(self, tenant_id: str, parent_task_id: uuid.UUID) -> int:
        val = await self._conn.fetchval(_SQL_COUNT_BY_PARENT_TASK, tenant_id, parent_task_id)
        return int(val or 0)

    async def list_by_root_task(
        self, tenant_id: str, root_task_id: uuid.UUID
    ) -> list[SubAgentDelegation]:
        rows = await self._conn.fetch(_SQL_LIST_BY_ROOT_TASK, tenant_id, root_task_id)
        return [_row_to_delegation(r) for r in rows]

    async def mark_awaiting(
        self,
        tenant_id: str,
        delegation_ids: list[uuid.UUID],
        *,
        parent_task_id: uuid.UUID,
        wait_mode: SubAgentWaitMode,
        wait_group_id: str,
        updated_at: datetime,
    ) -> None:
        if not delegation_ids:
            return
        await self._conn.execute(
            _SQL_MARK_AWAITING,
            tenant_id,
            delegation_ids,
            parent_task_id,
            wait_mode.value,
            wait_group_id,
            updated_at,
        )

    async def clear_wait_group(
        self,
        tenant_id: str,
        parent_task_id: uuid.UUID,
        wait_group_id: str,
        *,
        updated_at: datetime,
    ) -> None:
        await self._conn.execute(
            _SQL_CLEAR_WAIT_GROUP,
            tenant_id,
            parent_task_id,
            wait_group_id,
            updated_at,
        )

    async def update_terminal_by_child_task(
        self,
        tenant_id: str,
        child_task_id: uuid.UUID,
        *,
        status: SubAgentStatus,
        result_summary: str | None,
        finished_at: datetime,
    ) -> SubAgentDelegation | None:
        row = await self._conn.fetchrow(
            _SQL_UPDATE_TERMINAL_BY_CHILD_TASK,
            tenant_id,
            child_task_id,
            status.value,
            result_summary,
            finished_at,
        )
        return _row_to_delegation(row) if row is not None else None

    async def update_for_new_turn(
        self,
        tenant_id: str,
        delegation_id: uuid.UUID,
        *,
        parent_task_id: uuid.UUID,
        child_task_id: uuid.UUID,
        prompt: str,
        awaiting_parent: bool,
        wait_mode: SubAgentWaitMode,
        wait_group_id: str | None,
        updated_at: datetime,
        parent_tool_call_id: str,
    ) -> SubAgentDelegation | None:
        row = await self._conn.fetchrow(
            _SQL_UPDATE_NEW_TURN,
            tenant_id,
            delegation_id,
            parent_task_id,
            child_task_id,
            prompt,
            awaiting_parent,
            wait_mode.value,
            wait_group_id,
            updated_at,
            parent_tool_call_id,
        )
        return _row_to_delegation(row) if row is not None else None

    async def sum_usage_by_sessions(
        self, tenant_id: str, session_ids: list[uuid.UUID]
    ) -> dict[uuid.UUID, SessionUsageTotals]:
        if not session_ids:
            return {}
        rows = await self._conn.fetch(_SQL_SUM_USAGE_BY_SESSIONS, tenant_id, session_ids)
        totals: dict[uuid.UUID, SessionUsageTotals] = {}
        for row in rows:
            sid = uuid.UUID(str(row["session_id"]))
            totals[sid] = SessionUsageTotals(
                session_id=sid,
                input_tokens=int(row["input_tokens"] or 0),
                output_tokens=int(row["output_tokens"] or 0),
                total_tokens=int(row["total_tokens"] or 0),
                cost_micro_usd=int(row["cost_micro_usd"] or 0),
                tool_calls=int(row["tool_calls"] or 0),
            )
        return totals
