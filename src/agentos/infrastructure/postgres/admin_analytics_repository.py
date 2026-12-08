"""PostgresAdminAnalyticsRepository：平台商业监控与聚合分析只读仓储。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 源码中硬编码 SQL。
- 面向平台管理员控制通道，支持单库与多库分片部署（逐池查询后聚合）。
- 所有查询均为只读，绝不修改业务数据或干预用户执行。
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

LOGGER = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parent / "sql"
_ALLOWED_GRANULARITIES = frozenset({"hour", "day"})


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_EXECUTION_HEALTH = _load_sql("admin_execution_health.sql")
_SQL_EXECUTION_TOOL_STATS = _load_sql("admin_execution_tool_stats.sql")
_SQL_OUTBOX_FAILURES = _load_sql("admin_outbox_failures.sql")
_SQL_WORKER_HEALTH = _load_sql("admin_worker_health.sql")
_SQL_TENANT_USAGE_RANKING = _load_sql("admin_tenant_usage_ranking.sql")
_SQL_METRICS_TIMESERIES = _load_sql("admin_metrics_timeseries.sql")


def _utc_iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    normalized = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return normalized.isoformat()


async def _resolve_pools() -> list[Any]:
    """获取所有可用的控制通道数据库连接池（兼容单库与分库部署）。"""
    from agentos.bootstrap.metrics_runtime import (
        get_metrics_pool,
        get_metrics_pools_provider,
    )

    provider = get_metrics_pools_provider()
    if provider is not None:
        try:
            pools = await provider()
            if pools:
                return list(pools)
        except Exception:
            LOGGER.warning("枚举多租户连接池失败，回落默认连接池", exc_info=True)
    pool = get_metrics_pool()
    return [pool] if pool is not None else []


class PostgresAdminAnalyticsRepository:
    """跨租户管理面分析与健康度只读仓储。"""

    async def get_execution_health(
        self,
        *,
        hours: int = 24,
        tool_limit: int = 15,
        outbox_limit: int = 15,
    ) -> dict[str, Any]:
        """汇总 Durable Execution 状态/重试/耗时、工具失败排行、Outbox 失败原因与在线 Worker。"""
        since = datetime.now(UTC) - timedelta(hours=hours)
        pools = await _resolve_pools()

        by_status: dict[str, int] = {}
        total_executions = 0
        total_retries = 0
        weighted_duration_sum = 0.0
        max_p95_ms = 0.0

        tool_map: dict[str, dict[str, Any]] = {}
        outbox_map: dict[tuple[str, str], dict[str, Any]] = {}
        worker_map: dict[str, dict[str, Any]] = {}

        for pool in pools:
            try:
                status_rows = await pool.fetch(_SQL_EXECUTION_HEALTH, since)
                for row in status_rows:
                    status = str(row["status"])
                    count = int(row["total_count"] or 0)
                    retries = int(row["retry_count"] or 0)
                    avg_ms = float(row["avg_duration_ms"] or 0.0)
                    p95_ms = float(row["p95_duration_ms"] or 0.0)
                    by_status[status] = by_status.get(status, 0) + count
                    total_executions += count
                    total_retries += retries
                    weighted_duration_sum += avg_ms * count
                    if p95_ms > max_p95_ms:
                        max_p95_ms = p95_ms
            except Exception:
                LOGGER.warning("查询 Execution 健康状态失败，跳过该库", exc_info=True)

            try:
                tool_rows = await pool.fetch(_SQL_EXECUTION_TOOL_STATS, since, tool_limit)
                for row in tool_rows:
                    name = str(row["tool_name"])
                    item = tool_map.setdefault(
                        name,
                        {
                            "tool_name": name,
                            "total_calls": 0,
                            "succeeded_calls": 0,
                            "failed_calls": 0,
                            "timed_out_calls": 0,
                            "unknown_calls": 0,
                            "retry_count": 0,
                            "_duration_sum": 0.0,
                        },
                    )
                    calls = int(row["total_calls"] or 0)
                    item["total_calls"] += calls
                    item["succeeded_calls"] += int(row["succeeded_calls"] or 0)
                    item["failed_calls"] += int(row["failed_calls"] or 0)
                    item["timed_out_calls"] += int(row["timed_out_calls"] or 0)
                    item["unknown_calls"] += int(row["unknown_calls"] or 0)
                    item["retry_count"] += int(row["retry_count"] or 0)
                    item["_duration_sum"] += float(row["avg_duration_ms"] or 0.0) * calls
            except Exception:
                LOGGER.warning("查询工具执行统计失败，跳过该库", exc_info=True)

            try:
                outbox_rows = await pool.fetch(_SQL_OUTBOX_FAILURES, outbox_limit)
                for row in outbox_rows:
                    topic = str(row["topic"])
                    reason = str(row["failure_reason"])
                    key = (topic, reason)
                    existing = outbox_map.get(key)
                    failed_at = _utc_iso(row["last_failed_at"])
                    if existing is None:
                        outbox_map[key] = {
                            "topic": topic,
                            "failure_reason": reason,
                            "failed_count": int(row["failed_count"] or 0),
                            "last_failed_at": failed_at,
                        }
                    else:
                        existing["failed_count"] += int(row["failed_count"] or 0)
                        if failed_at and (
                            not existing["last_failed_at"] or failed_at > existing["last_failed_at"]
                        ):
                            existing["last_failed_at"] = failed_at
            except Exception:
                LOGGER.warning("查询 Outbox 失败分布失败，跳过该库", exc_info=True)

            try:
                worker_rows = await pool.fetch(_SQL_WORKER_HEALTH)
                for row in worker_rows:
                    wid = str(row["worker_id"])
                    last_seen = _utc_iso(row["last_seen_at"])
                    existing = worker_map.get(wid)
                    if existing is None:
                        worker_map[wid] = {
                            "worker_id": wid,
                            "active_tasks": int(row["active_tasks"] or 0),
                            "active_executions": int(row["active_executions"] or 0),
                            "last_seen_at": last_seen,
                        }
                    else:
                        existing["active_tasks"] += int(row["active_tasks"] or 0)
                        existing["active_executions"] += int(row["active_executions"] or 0)
                        if last_seen and (
                            not existing["last_seen_at"] or last_seen > existing["last_seen_at"]
                        ):
                            existing["last_seen_at"] = last_seen
            except Exception:
                LOGGER.warning("查询活跃 Worker 状态失败，跳过该库", exc_info=True)

        tools_list: list[dict[str, Any]] = []
        for item in tool_map.values():
            calls = item["total_calls"]
            err_total = item["failed_calls"] + item["timed_out_calls"] + item["unknown_calls"]
            tools_list.append(
                {
                    "tool_name": item["tool_name"],
                    "total_calls": calls,
                    "succeeded_calls": item["succeeded_calls"],
                    "failed_calls": item["failed_calls"],
                    "timed_out_calls": item["timed_out_calls"],
                    "unknown_calls": item["unknown_calls"],
                    "retry_count": item["retry_count"],
                    "failure_rate": round((err_total / calls) * 100.0, 2) if calls > 0 else 0.0,
                    "avg_duration_ms": round(item["_duration_sum"] / calls, 1)
                    if calls > 0
                    else 0.0,
                }
            )
        tools_list.sort(
            key=lambda x: (
                x["failed_calls"] + x["timed_out_calls"] + x["unknown_calls"],
                x["total_calls"],
            ),
            reverse=True,
        )

        outbox_failures = sorted(
            outbox_map.values(),
            key=lambda x: (x["failed_count"], x["last_failed_at"] or ""),
            reverse=True,
        )[:outbox_limit]

        workers = sorted(
            worker_map.values(),
            key=lambda x: (x["active_tasks"] + x["active_executions"], x["last_seen_at"] or ""),
            reverse=True,
        )

        avg_duration_ms = (
            round(weighted_duration_sum / total_executions, 1) if total_executions > 0 else 0.0
        )
        return {
            "window_hours": hours,
            "total_executions": total_executions,
            "total_retries": total_retries,
            "avg_duration_ms": avg_duration_ms,
            "p95_duration_ms": round(max_p95_ms, 1),
            "by_status": by_status,
            "tools": tools_list[:tool_limit],
            "outbox_failures": outbox_failures,
            "active_workers": workers,
        }

    async def get_tenant_billing_ranking(
        self,
        *,
        days: int = 7,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """跨租户汇总窗口内 Token、权威费用、工具调用与任务成功率排行。"""
        since = datetime.now(UTC) - timedelta(days=days)
        pools = await _resolve_pools()
        merged: dict[str, dict[str, Any]] = {}

        for pool in pools:
            try:
                rows = await pool.fetch(_SQL_TENANT_USAGE_RANKING, since, limit)
            except Exception:
                LOGGER.warning("查询租户计费排行失败，跳过该库", exc_info=True)
                continue
            for row in rows:
                tid = str(row["tenant_id"])
                item = merged.setdefault(
                    tid,
                    {
                        "tenant_id": tid,
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "total_tokens": 0,
                        "tool_calls": 0,
                        "cost_micro_usd": 0,
                        "unresolved_cost_records": 0,
                        "task_total": 0,
                        "task_completed": 0,
                        "task_failed": 0,
                    },
                )
                item["input_tokens"] += int(row["input_tokens"] or 0)
                item["output_tokens"] += int(row["output_tokens"] or 0)
                item["total_tokens"] += int(row["total_tokens"] or 0)
                item["tool_calls"] += int(row["tool_calls"] or 0)
                item["cost_micro_usd"] += int(row["cost_micro_usd"] or 0)
                item["unresolved_cost_records"] += int(row["unresolved_cost_records"] or 0)
                item["task_total"] += int(row["task_total"] or 0)
                item["task_completed"] += int(row["task_completed"] or 0)
                item["task_failed"] += int(row["task_failed"] or 0)

        results: list[dict[str, Any]] = []
        for item in merged.values():
            total_tasks = item["task_total"]
            success_rate = (
                round((item["task_completed"] / total_tasks) * 100.0, 2)
                if total_tasks > 0
                else 100.0
            )
            results.append(
                {
                    **item,
                    "cost_usd": round(item["cost_micro_usd"] / 1_000_000, 6),
                    "task_success_rate": success_rate,
                }
            )
        results.sort(
            key=lambda x: (x["cost_micro_usd"], x["total_tokens"], x["task_total"]),
            reverse=True,
        )
        return results[:limit]

    async def get_metrics_timeseries(
        self,
        *,
        granularity: str = "hour",
        hours: int = 24,
    ) -> list[dict[str, Any]]:
        """按小时或天返回趋势时间序列（严格白名单校验粒度）。"""
        if granularity not in _ALLOWED_GRANULARITIES:
            raise ValueError(f"不支持的时间粒度：{granularity!r}，仅允许 hour 或 day")
        since = datetime.now(UTC) - timedelta(hours=hours)
        pools = await _resolve_pools()
        buckets: dict[str, dict[str, Any]] = {}

        for pool in pools:
            try:
                rows = await pool.fetch(_SQL_METRICS_TIMESERIES, granularity, since)
            except Exception:
                LOGGER.warning("查询趋势时间序列失败，跳过该库", exc_info=True)
                continue
            for row in rows:
                bucket_iso = _utc_iso(row["bucket"])
                if not bucket_iso:
                    continue
                item = buckets.setdefault(
                    bucket_iso,
                    {
                        "bucket": bucket_iso,
                        "total_tokens": 0,
                        "cost_micro_usd": 0,
                        "tool_calls": 0,
                        "task_total": 0,
                        "task_failed": 0,
                    },
                )
                item["total_tokens"] += int(row["total_tokens"] or 0)
                item["cost_micro_usd"] += int(row["cost_micro_usd"] or 0)
                item["tool_calls"] += int(row["tool_calls"] or 0)
                item["task_total"] += int(row["task_total"] or 0)
                item["task_failed"] += int(row["task_failed"] or 0)

        ordered = sorted(buckets.values(), key=lambda x: x["bucket"])
        for item in ordered:
            item["cost_usd"] = round(item["cost_micro_usd"] / 1_000_000, 6)
        return ordered
