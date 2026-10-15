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

    rows = await _collect_business_rows()
    if rows is None:
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")

    lines.extend(_render_business_rows(rows))
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")


async def _collect_business_rows() -> list[dict[str, Any]] | None:
    """收集业务投影行;多库部署下逐库查询后按 (metric,label) 求和。

    返回 None 表示无可查询池(运行时指标段仍输出);单库查询失败时回退为
    None(与旧行为一致,业务段缺失而非 500)。任一租户库失败则跳过该库并告警。
    """
    from agentos.bootstrap.metrics_runtime import (
        get_metrics_pool,
        get_metrics_pools_provider,
    )

    provider = get_metrics_pools_provider()
    if provider is not None:
        try:
            pools = await provider()
        except Exception:
            LOGGER.warning("枚举租户库失败，本次抓取仅含运行时指标", exc_info=True)
            return None
        if not pools:
            pool = get_metrics_pool()
            pools = [pool] if pool is not None else []
        aggregated: dict[tuple[str, str], float] = {}
        any_ok = False
        for pool in pools:
            try:
                rows = await pool.fetch(_SQL_SNAPSHOT)
            except Exception:
                LOGGER.warning("业务指标投影查询失败，跳过该库", exc_info=True)
                continue
            any_ok = True
            for row in rows:
                key = (str(row["metric"]), str(row["label"] or ""))
                aggregated[key] = aggregated.get(key, 0.0) + float(row["value"])
        if not any_ok:
            return None
        return [
            {"metric": metric, "label": label, "value": value}
            for (metric, label), value in aggregated.items()
        ]

    pool = get_metrics_pool()
    if pool is None:
        return None
    try:
        rows = await pool.fetch(_SQL_SNAPSHOT)
    except Exception:
        # 业务段抓取失败：只记日志，不使整个 /metrics 失败。
        LOGGER.warning("业务指标投影查询失败，本次抓取仅含运行时指标", exc_info=True)
        return None
    return [dict(row) for row in rows]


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
