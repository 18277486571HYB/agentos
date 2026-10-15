"""/metrics 业务投影用的进程级连接池引用。

为什么独立于容器：API 进程的池在 lifespan 中创建并注入 FastAPI
app.state，而 /metrics 路由是模块级函数，取 state 需要穿过 request。
这里用模块级引用持有「控制通道池或主池」，由 api_factory 在 lifespan
启动时设置、关闭时清空；进程内唯一，无并发竞争。
"""

from __future__ import annotations

import asyncpg  # type: ignore[import-untyped]

_pool: asyncpg.Pool | None = None


def set_metrics_pool(pool: asyncpg.Pool | None) -> None:
    global _pool
    _pool = pool


def get_metrics_pool() -> asyncpg.Pool | None:
    return _pool
