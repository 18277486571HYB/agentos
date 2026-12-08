"""PostgresAdminQueryRepository：平台管理控制台只读查询的实现。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务；只读查询，不显式提交。
- tenant_id 由管理面（请求头解析出的目标租户）显式传入，配合 RLS。
- 不引入任何 ORM，仅使用 asyncpg 原生连接。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.admin_view import (
    AdminEventSummary,
    AdminPageView,
    AdminRunSummary,
    AdminSessionSummary,
    AdminTaskSummary,
    EventToolCall,
    EventToolDetail,
    EventUsageFacts,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SESSION_LIST = _load_sql("admin_session_list.sql")
_SQL_TASK_LIST = _load_sql("admin_task_list.sql")
_SQL_RUN_LIST = _load_sql("admin_run_list.sql")
_SQL_EVENT_LIST = _load_sql("admin_event_list.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _event_usage(row: asyncpg.Record) -> EventUsageFacts | None:
    """把事件行里提取出的计量列组装成用量事实；全为空时返回 None。"""

    def _int(name: str) -> int | None:
        value = row.get(name)
        return int(value) if value is not None else None

    def _str(name: str) -> str | None:
        value = row.get(name)
        return str(value) if value is not None else None

    facts = EventUsageFacts(
        cost_micro_usd=_int("usage_cost_micro_usd"),
        cost_status=_str("usage_cost_status"),
        input_tokens=_int("usage_input_tokens"),
        output_tokens=_int("usage_output_tokens"),
        total_tokens=_int("usage_total_tokens"),
        model_id=_str("usage_model_id"),
        tool_name=_str("usage_tool_name"),
        tool_status=_str("tool_status"),
        operation_id=_str("usage_operation_id"),
        request_id=_str("usage_request_id"),
    )
    return None if facts.is_empty else facts


def _parse_tool_calls(raw: Any) -> tuple[EventToolCall, ...]:
    """jsonb 数组可能以 str 或 list 返回；逐项转成 EventToolCall。"""
    if raw is None:
        return ()
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return ()
    if not isinstance(raw, list):
        return ()
    calls: list[EventToolCall] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        calls.append(
            EventToolCall(
                call_id=_as_str(item.get("id")),
                name=_as_str(item.get("name")),
                arguments=_as_str(item.get("arguments")),
            )
        )
    return tuple(calls)


def _as_str(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _optional_str(value: object) -> str | None:
    return str(value) if value is not None else None


def _event_tool(row: asyncpg.Record) -> EventToolDetail | None:
    """把工具相关列组装成执行细节；没有任何工具信息时返回 None。"""

    def _str(name: str) -> str | None:
        value = row.get(name)
        return str(value) if value is not None else None

    def _int(name: str) -> int | None:
        value = row.get(name)
        return int(value) if value is not None else None

    detail = EventToolDetail(
        calls=_parse_tool_calls(row.get("tool_calls")),
        name=_str("usage_tool_name"),
        call_id=_str("tool_call_id"),
        call_index=_int("tool_call_index"),
        call_ordinal=_int("tool_call_ordinal"),
        output=_str("tool_output"),
        error=_str("tool_error"),
        operation_id=_str("usage_operation_id"),
        status=_str("tool_status"),
    )
    return None if detail.is_empty else detail


def _total(rows: list[asyncpg.Record]) -> int:
    """从窗口计数列取过滤后总行数；空页（0 行）时 count() OVER () 无行输出。"""
    return int(rows[0]["total_count"]) if rows else 0


class PostgresAdminQueryRepository:
    """asyncpg 实现的 AdminQueryRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def list_sessions(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminSessionSummary]:
        rows = await self._conn.fetch(_SQL_SESSION_LIST, tenant_id, status, limit, offset)
        items = [
            AdminSessionSummary(
                id=uuid.UUID(str(row["id"])),
                user_id=str(row["user_id"]),
                title=str(row["title"]),
                status=str(row["status"]),
                created_at=_utc(row["created_at"]) or datetime.now(UTC),
                updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
            )
            for row in rows
        ]
        return AdminPageView(items=items, total=_total(rows))

    async def list_tasks(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        session_id: uuid.UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminTaskSummary]:
        rows = await self._conn.fetch(_SQL_TASK_LIST, tenant_id, status, session_id, limit, offset)
        items = [
            AdminTaskSummary(
                id=uuid.UUID(str(row["id"])),
                session_id=uuid.UUID(str(row["session_id"])),
                agent_run_id=(uuid.UUID(str(row["agent_run_id"])) if row["agent_run_id"] else None),
                status=str(row["status"]),
                input_preview=row["input_preview"],
                output_preview=row["output_preview"],
                error_message=row["error_message"],
                created_at=_utc(row["created_at"]) or datetime.now(UTC),
                updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
                finished_at=_utc(row["finished_at"]),
            )
            for row in rows
        ]
        return AdminPageView(items=items, total=_total(rows))

    async def list_runs(
        self,
        *,
        tenant_id: str,
        status: str | None = None,
        session_id: uuid.UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> AdminPageView[AdminRunSummary]:
        rows = await self._conn.fetch(_SQL_RUN_LIST, tenant_id, status, session_id, limit, offset)
        items = [
            AdminRunSummary(
                id=uuid.UUID(str(row["id"])),
                agent_id=str(row["agent_id"]),
                status=str(row["status"]),
                metadata=self._json_or_empty(row["metadata"]),
                created_at=_utc(row["created_at"]) or datetime.now(UTC),
                updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
                finished_at=_utc(row["finished_at"]),
            )
            for row in rows
        ]
        return AdminPageView(items=items, total=_total(rows))

    async def list_events(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID | None = None,
        task_id: uuid.UUID | None = None,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        q: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> AdminPageView[AdminEventSummary]:
        rows = await self._conn.fetch(
            _SQL_EVENT_LIST,
            tenant_id,
            session_id,
            event_type,
            since,
            until,
            q,
            limit,
            offset,
            task_id,
        )
        items = [
            AdminEventSummary(
                id=uuid.UUID(str(row["id"])),
                session_id=uuid.UUID(str(row["session_id"])),
                sequence=int(row["sequence"]),
                event_type=str(row["event_type"]),
                occurred_at=_utc(row["occurred_at"]) or datetime.now(UTC),
                payload_preview=str(row["payload_preview"] or ""),
                payload_size=int(row["payload_size"] or 0),
                usage=_event_usage(row),
                task_id=uuid.UUID(str(row["task_id"])) if row.get("task_id") else None,
                task_status=_optional_str(row.get("task_status")),
                task_error=_optional_str(row.get("task_error")),
                tool=_event_tool(row),
            )
            for row in rows
        ]
        return AdminPageView(items=items, total=_total(rows))

    @staticmethod
    def _json_or_empty(raw: Any) -> dict[str, Any]:
        """JSONB 列可能以 str（文本模式）或 dict（自动解析）返回。"""
        if isinstance(raw, str):
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        if isinstance(raw, dict):
            return raw
        return {}
