"""租户数据导出的读取器：按租户库把业务数据读成可序列化结构。

定位：这是**运维/合规**用途的只读导出，不属于业务仓储，因此不挂在 UnitOfWork
上——它要跨多张表一次性读取，且不需要事务边界语义。SQL 直接写在本模块里
（基础设施层允许持有 SQL；仓储那条「SQL 放 sql/ 目录」的规则针对按聚合拆分的
仓库，这里是一份整体清单，拆成九个文件反而更难维护）。

安全：
- 只读，不写任何表。
- 每个查询都在**同一连接的事务内**先 ``set_config('app.tenant_id', ..., true)``，
  RLS 因此只放行该租户行；事务结束自动失效，不会泄漏到连接池的后续使用。
- 事件表可能很大，导出默认限制条数并显式标注 ``truncated``，不假装是全集。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Protocol

from agentos.infrastructure.postgres.tenant_context import tenant_scope

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

LOGGER = logging.getLogger(__name__)

# 各表的导出口径：只带业务可读列，不含 DSN / 签名密钥之类的基础设施字段。
_ROWS_SQL: dict[str, str] = {
    "sessions": """
        SELECT id, tenant_id, user_id, title, status, config, metadata,
               created_at, updated_at
          FROM sessions ORDER BY created_at
    """,
    "tasks": """
        SELECT id, tenant_id, session_id, agent_run_id, status,
               input_message, output_message, error_message,
               created_at, updated_at, finished_at
          FROM tasks ORDER BY created_at
    """,
    "artifacts": """
        SELECT id, tenant_id, task_id, run_id, step_id, artifact_type,
               display_name, mime_type, size_bytes, status, created_at, updated_at
          FROM artifacts ORDER BY created_at
    """,
    "approvals": """
        SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
               expires_at, decided_by, decision_reason, metadata,
               created_at, updated_at
          FROM approvals ORDER BY created_at
    """,
    "tool_grants": """
        SELECT tenant_id, user_id, tool_name, granted_by, reason, created_at
          FROM os_tool_grants ORDER BY user_id, tool_name
    """,
    "settings": """
        SELECT tenant_id, key, value, version, updated_at
          FROM agent_settings ORDER BY key
    """,
}

_EVENTS_SQL = """
    SELECT id, tenant_id, session_id, task_id, event_type, sequence,
           schema_version, step_index, correlation_id, payload, occurred_at
      FROM agent_events ORDER BY occurred_at
     LIMIT $1
"""

_COUNT_SQL = """
    SELECT
      (SELECT count(*) FROM sessions)         AS sessions,
      (SELECT count(*) FROM tasks)            AS tasks,
      (SELECT count(*) FROM agent_events)     AS events,
      (SELECT count(*) FROM artifacts)        AS artifacts,
      (SELECT count(*) FROM approvals)        AS approvals,
      (SELECT count(*) FROM os_tool_grants)   AS tool_grants,
      (SELECT count(*) FROM usage_records)    AS usage_records
"""


class PoolManagerPort(Protocol):
    async def pool_for(self, tenant_id: str) -> asyncpg.Pool: ...


class TenantDataExportReader:
    """按租户库读取可导出的业务数据。"""

    def __init__(self, *, pool_manager: PoolManagerPort, event_limit: int = 10_000) -> None:
        self._pool_manager = pool_manager
        self._event_limit = event_limit

    async def read(self, tenant_id: str) -> dict[str, Any]:
        """返回 {counts, rows, events} 三段；events 超限时 truncated=true。"""
        pool = await self._pool_manager.pool_for(tenant_id)
        with tenant_scope(tenant_id):
            async with pool.acquire() as conn, conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', $1, true)", tenant_id)
                counts = dict(await conn.fetchrow(_COUNT_SQL) or {})
                rows: dict[str, list[dict[str, Any]]] = {}
                for name, sql in _ROWS_SQL.items():
                    rows[name] = [dict(r) for r in await conn.fetch(sql)]
                events = [dict(r) for r in await conn.fetch(_EVENTS_SQL, self._event_limit)]
        truncated = int(counts.get("events", 0)) > len(events)
        if truncated:
            LOGGER.warning(
                "租户导出的事件被截断",
                extra={"tenant_id": tenant_id, "exported": len(events)},
            )
        return {
            "counts": counts,
            "rows": rows,
            "events": events,
            "events_truncated": truncated,
            "events_limit": self._event_limit,
        }
