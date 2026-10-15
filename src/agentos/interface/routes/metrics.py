"""/metrics 端点：进程运行时指标 + Worker 链路健康投影。

设计：
- 运行时指标（HTTP 计数/延迟/进行中）来自进程内注册表，零开销。
- 业务指标从 PostgreSQL 投影，**每次抓取时实时查询**（控制通道、跨租户
  全局视角），抓取失败时输出该段缺失而不是 500——Prometheus 的
  scrape 失败告警由 up==0 承担，业务段缺失可用 absent() 告警。
- /metrics 在 AuthMiddleware 的 skip_paths 中（无需认证）；部署时必须
  由网络层限制来源（仅内网采集器可达），不能暴露到公网。
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]
from fastapi import APIRouter
from fastapi.responses import PlainTextResponse

from agentos.infrastructure.observability.metrics import REGISTRY

LOGGER = logging.getLogger(__name__)

router = APIRouter(tags=["运维"])

_SQL_DIR = Path(__file__).resolve().parents[2] / "infrastructure" / "postgres" / "sql"
_SQL_SNAPSHOT = (_SQL_DIR / "observability_snapshot.sql").read_text(encoding="utf-8")

# 业务投影段的前缀说明（与 SQL 中 metric 名一一对应）
_HELP = {
    "agentos_outbox_pending": "Outbox 中待投递的消息数",
    "agentos_outbox_failed": "Outbox 中进入失败终态（DB DLQ）的消息数",
    "agentos_tasks_by_status": "Task 按状态的当前数量",
    "agentos_cost_pending_reconciliation": "已结算 token、尚无费用终态的模型调用数",
    "agentos_cost_unresolved_total": "对账窗口外标记为费用未知的调用累计数",
    "agentos_tokens_24h": "近 24 小时 token 用量（input/output）",
    "agentos_cost_micro_usd_24h": "近 24 小时权威费用合计（微美元）",
}

# 累计值（只增不减）用 counter；瞬时快照（会随时间回落）用 gauge。
_TYPE_COUNTER = {"agentos_cost_unresolved_total"}


@router.get("/metrics", response_class=PlainTextResponse, include_in_schema=False)
async def metrics() -> PlainTextResponse:
    """输出 Prometheus 文本格式指标。"""
    lines: list[str] = [REGISTRY.render().rstrip("\n")]

    pool = _snapshot_pool()
    if pool is None:
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")

    try:
        rows = await pool.fetch(_SQL_SNAPSHOT)
    except Exception:
        # 业务段抓取失败：只记日志，不使整个 /metrics 失败。
        LOGGER.warning("业务指标投影查询失败，本次抓取仅含运行时指标", exc_info=True)
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")

    lines.extend(_render_business_rows(rows))
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")


def _snapshot_pool() -> asyncpg.Pool | None:
    """取业务投影用的连接池：优先控制通道，回落主池。"""
    from agentos.bootstrap.metrics_runtime import get_metrics_pool

    return get_metrics_pool()


def _render_business_rows(rows: list[Any]) -> list[str]:
    from agentos.infrastructure.observability.metrics import _format_number

    out: list[str] = []
    seen: set[str] = set()
    for row in rows:
        metric = f"agentos_{row['metric']}"
        label = row["label"]
        value = float(row["value"])
        if metric not in seen:
            seen.add(metric)
            help_text = _HELP.get(metric, "")
            metric_type = "counter" if metric in _TYPE_COUNTER else "gauge"
            if help_text:
                out.append(f"# HELP {metric} {help_text}")
            out.append(f"# TYPE {metric} {metric_type}")
        rendered = _format_number(value)
        if label:
            out.append(f'{metric}{{status="{label}"}} {rendered}')
        else:
            out.append(f"{metric} {rendered}")
    return out
