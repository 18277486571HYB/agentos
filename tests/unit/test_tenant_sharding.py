"""租户分库路由:平台作用域回落 + /metrics 跨库聚合的回归测试。

覆盖两个真实踩过的坑（分库启用后 API 直接启动失败）：
1. `__platform__` 是平台内置数据的哨兵租户，不是可路由业务租户；按模板
   合成 agentos___platform__ 会指向不存在的库，路由必须回落主池。
2. /metrics 业务投影在多库模式下须逐库求和且只算一次（不得把主池重复计入，
   否则租户库已被计入的指标会被翻倍）。
"""

from __future__ import annotations

import asyncio
from typing import Any

from agentos.bootstrap import metrics_runtime
from agentos.infrastructure.postgres.tenant_directory import TenantDatabaseDirectory
from agentos.infrastructure.postgres.tenant_pool_manager import TenantPoolManager
from agentos.interface.routes import metrics as metrics_module


class _FakePool:
    """只实现 fetch 的假池：返回预设的业务投影行。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def fetch(self, _sql: str) -> list[dict[str, Any]]:
        return self.rows


def _manager() -> tuple[TenantPoolManager, _FakePool]:
    main_pool = _FakePool([])
    directory = TenantDatabaseDirectory(
        control_pool=main_pool,  # type: ignore[arg-type]
        template="postgresql://u:p@h:5432/agentos_{tenant_id}",
    )
    return TenantPoolManager(main_pool=main_pool, directory=directory), main_pool  # type: ignore[arg-type]


def test_platform_scope_routes_to_main_pool() -> None:
    """平台哨兵不得被合成为真实租户库 DSN。"""
    manager, main_pool = _manager()
    assert asyncio.run(manager.pool_for("__platform__")) is main_pool
    assert manager.pool_for_sync("__platform__") is main_pool


def test_business_tenant_not_short_circuited() -> None:
    """回归防线：业务租户仍走模板解析，不被平台特例一起短路。"""
    manager, main_pool = _manager()
    seen: list[str] = []

    async def _fake_create(tenant_id: str, dsn: str) -> Any:
        seen.append(f"{tenant_id}|{dsn}")
        return _FakePool([])

    manager._get_or_create = _fake_create  # type: ignore[assignment]
    resolved = asyncio.run(manager.pool_for("chatmov-primary"))
    assert resolved is not main_pool
    assert seen and seen[0].startswith(
        "chatmov-primary|postgresql://u:p@h:5432/agentos_chatmov-primary"
    )


def test_metrics_fanout_sums_each_pool_once() -> None:
    """/metrics 多库聚合：两库各 3 → 报表 6；主池旧数据不重复计入。"""
    pool_a = _FakePool([{"metric": "tasks_by_status", "label": "completed", "value": 3}])
    pool_b = _FakePool([{"metric": "tasks_by_status", "label": "completed", "value": 3}])
    main_pool = _FakePool([{"metric": "tasks_by_status", "label": "completed", "value": 999}])

    async def _provider() -> list[Any]:
        return [pool_a, pool_b]

    metrics_runtime.set_metrics_pool(main_pool)  # type: ignore[arg-type]
    metrics_runtime.set_metrics_pools_provider(_provider)
    try:
        rows = asyncio.run(metrics_module._collect_business_rows())
    finally:
        metrics_runtime.set_metrics_pool(None)
        metrics_runtime.set_metrics_pools_provider(None)

    assert rows is not None
    completed = [r for r in rows if r["metric"] == "tasks_by_status" and r["label"] == "completed"]
    assert len(completed) == 1
    assert completed[0]["value"] == 6


def test_metrics_single_db_falls_back_to_main_pool() -> None:
    """单库兼容：provider 返回空列表时回落主池，行为与改造前一致。"""
    main_pool = _FakePool([{"metric": "tasks_by_status", "label": "pending", "value": 5}])

    async def _empty_provider() -> list[Any]:
        return []

    metrics_runtime.set_metrics_pool(main_pool)  # type: ignore[arg-type]
    metrics_runtime.set_metrics_pools_provider(_empty_provider)
    try:
        rows = asyncio.run(metrics_module._collect_business_rows())
    finally:
        metrics_runtime.set_metrics_pool(None)
        metrics_runtime.set_metrics_pools_provider(None)

    assert rows is not None
    assert [r["value"] for r in rows if r["label"] == "pending"] == [5]
