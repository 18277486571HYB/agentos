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
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.usage import UsageCategory, UsageRecord

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("usage_insert.sql")
_SQL_SUM_TOKENS = _load_sql("usage_sum_tokens.sql")
_SQL_SUM_TOOL_CALLS = _load_sql("usage_sum_tool_calls.sql")


class PostgresUsageRepository:
    """asyncpg 实现的 UsageRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def save(self, record: UsageRecord) -> None:
        """追加一条用量记录（append-only，不可覆盖）。"""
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

