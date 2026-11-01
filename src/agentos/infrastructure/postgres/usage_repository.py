"""PostgresUsageRepository：基于 asyncpg 实现 UsageRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- UsageRecord 是 append-only 事实，save() 只做 INSERT，不允许 upsert。
- 接受 Connection，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM。
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.usage import (
    CostReconciliationItem,
    ToolUsageSummary,
    UsageCategory,
    UsageModelSummary,
    UsageRecord,
    UsageRecordPage,
    UsageSummary,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("usage_insert.sql")
_SQL_SUM_TOKENS = _load_sql("usage_sum_tokens.sql")
_SQL_SUM_TOOL_CALLS = _load_sql("usage_sum_tool_calls.sql")
_SQL_SUMMARY = _load_sql("usage_summary.sql")
_SQL_SUMMARY_BY_MODEL = _load_sql("usage_summary_by_model.sql")
_SQL_SUMMARY_TOOLS = _load_sql("usage_summary_tools.sql")
_SQL_LIST_RECORDS = _load_sql("usage_list_records.sql")
_SQL_COUNT_RECORDS = _load_sql("usage_count_records.sql")
_SQL_COST_PENDING = _load_sql("usage_cost_pending.sql")
_SQL_COST_EXPIRED = _load_sql("usage_cost_expired.sql")
_SQL_IDEMPOTENCY_CLAIM = _load_sql("usage_idempotency_claim.sql")


class PostgresUsageRepository:
    """asyncpg 实现的 UsageRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def save(self, record: UsageRecord) -> None:
        """追加一条用量记录(append-only);幂等由键表认领保证。

        同一 (tenant_id, correlation_id, category) 只有首次认领成功才写事实行;
        重复(任务重试/恢复)认领失败时静默跳过,不重复计数。
        无 correlation_id 的记录(旧路径)不参与认领,直接写入。
        """
        if record.correlation_id:
            claimed = await self._conn.fetchval(
                _SQL_IDEMPOTENCY_CLAIM,
                record.tenant_id,
                record.correlation_id,
                record.category.value,
            )
            if claimed is None:
                return
        await self._conn.execute(
            _SQL_INSERT,
            record.id,
            record.tenant_id,
            record.agent_id,
            record.session_id,
            record.task_id,
            record.run_id,
            record.category.value,
            record.quantity,
            record.model_id,
            record.unit_cost_micro_usd,
            record.correlation_id,
            json.dumps(record.metadata, ensure_ascii=False),
            record.occurred_at,
        )

    async def sum_tokens_by_tenant(
        self,
        tenant_id: str,
        *,
        since: datetime,
    ) -> int:
        """统计租户在给定时间之后的 token 累计用量（输入 + 输出 token）。"""
        row = await self._conn.fetchrow(_SQL_SUM_TOKENS, tenant_id, since)
        if row is None:
            return 0
        return int(row["total_tokens"])

    async def sum_tool_calls_by_tenant(
        self,
        tenant_id: str,
        *,
        since: datetime,
    ) -> int:
        """统计租户在给定时间之后的工具调用累计次数。"""
        row = await self._conn.fetchrow(_SQL_SUM_TOOL_CALLS, tenant_id, since)
        if row is None:
            return 0
        return int(row["total_tool_calls"])

    async def list_pending_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        """列出「已结算 token、对账窗口内、尚未写入费用终态」的模型调用。"""
        rows = await self._conn.fetch(_SQL_COST_PENDING, limit, window_seconds)
        return self._to_items(rows)

    async def summarize_usage(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        session_id: uuid.UUID | None = None,
        model_limit: int = 10,
    ) -> UsageSummary:
        """聚合租户在时间窗口内的用量总账，并返回按费用倒序的模型明细。"""
        row = await self._conn.fetchrow(_SQL_SUMMARY, tenant_id, since, until, session_id)
        model_rows = await self._conn.fetch(
            _SQL_SUMMARY_BY_MODEL, tenant_id, since, until, session_id, model_limit
        )
        models = tuple(
            UsageModelSummary(
                model_id=str(item["model_id"]),
                input_tokens=int(item["input_tokens"]),
                output_tokens=int(item["output_tokens"]),
                cost_micro_usd=int(item["cost_micro_usd"]),
                unresolved_cost_records=int(item["unresolved_cost_records"]),
            )
            for item in model_rows
        )
        if row is None:
            return UsageSummary(
                tenant_id=tenant_id,
                since=since,
                input_tokens=0,
                output_tokens=0,
                tool_calls=0,
                cost_micro_usd=0,
                cost_records=0,
                unresolved_cost_records=0,
                record_count=0,
                model_count=0,
                models=models,
                until=until,
            )
        return UsageSummary(
            tenant_id=tenant_id,
            since=since,
            input_tokens=int(row["input_tokens"]),
            output_tokens=int(row["output_tokens"]),
            tool_calls=int(row["tool_calls"]),
            cost_micro_usd=int(row["cost_micro_usd"]),
            cost_records=int(row["cost_records"]),
            unresolved_cost_records=int(row["unresolved_cost_records"]),
            record_count=int(row["record_count"]),
            model_count=int(row["model_count"]),
            models=models,
            until=until,
        )

    async def summarize_tools(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        session_id: uuid.UUID | None = None,
    ) -> list[ToolUsageSummary]:
        """按工具聚合调用次数；只有次数事实，没有任何价格或金额。"""
        rows = await self._conn.fetch(_SQL_SUMMARY_TOOLS, tenant_id, since, until, session_id)
        return [
            ToolUsageSummary(
                tool_name=str(row["tool_name"]),
                attempts=int(row["attempts"]),
                logical_calls=int(row["logical_calls"]),
                success=int(row["success"]),
                failed=int(row["failed"]),
                unknown=int(row["unknown"]),
            )
            for row in rows
        ]

    async def list_records(
        self,
        tenant_id: str,
        *,
        since: datetime,
        until: datetime | None = None,
        category: UsageCategory | None = None,
        tool_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> UsageRecordPage:
        """按时间倒序返回用量明细，附带同条件总数。"""
        category_value = category.value if category is not None else None
        rows = await self._conn.fetch(
            _SQL_LIST_RECORDS, tenant_id, since, until, category_value, tool_name, limit, offset
        )
        total_row = await self._conn.fetchrow(
            _SQL_COUNT_RECORDS, tenant_id, since, until, category_value, tool_name
        )
        return UsageRecordPage(
            items=tuple(self._to_record(row) for row in rows),
            total=int(total_row["total"]) if total_row is not None else 0,
        )

    def _to_record(self, row: asyncpg.Record) -> UsageRecord:
        metadata = row["metadata"]
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        return UsageRecord(
            id=row["id"],
            tenant_id=row["tenant_id"],
            agent_id=row["agent_id"],
            session_id=row["session_id"],
            task_id=row["task_id"],
            run_id=row["run_id"],
            category=UsageCategory(row["category"]),
            quantity=int(row["quantity"]),
            model_id=row["model_id"],
            unit_cost_micro_usd=int(row["unit_cost_micro_usd"]),
            correlation_id=row["correlation_id"],
            metadata=dict(metadata or {}),
            occurred_at=row["occurred_at"],
        )

    async def list_expired_cost(
        self, *, limit: int, window_seconds: float
    ) -> list[CostReconciliationItem]:
        """列出「对账窗口已过、仍无权威费用」的调用，供写入放弃标记。"""
        rows = await self._conn.fetch(_SQL_COST_EXPIRED, limit, window_seconds)
        return self._to_items(rows)

    def _to_items(self, rows: list[asyncpg.Record]) -> list[CostReconciliationItem]:
        return [
            CostReconciliationItem(
                tenant_id=row["tenant_id"],
                agent_id=row["agent_id"],
                session_id=row["session_id"],
                task_id=row["task_id"],
                run_id=row["run_id"],
                model_id=row["model_id"],
                correlation_id=row["correlation_id"],
                step_index=row["step_index"],
                input_tokens=int(row["input_tokens"]),
                output_tokens=int(row["output_tokens"]),
                total_tokens=int(row["total_tokens"]),
                request_id=row["request_id"],
            )
            for row in rows
        ]
