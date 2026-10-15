"""非 UoW 池连接的租户绑定辅助。

背景：PostgresUnitOfWork 在事务开始时注入 app.tenant_id，但少数读路径
（SSE hydration 的 _PoolEventReader、RunRepository 池模式）直接从池取连接，
不经 UoW。RLS 启用且应用角色非超级用户时，这些路径必须同样绑定租户，
否则 fail-closed 导致查询为空。

语义：当前作用域无租户时不做任何包装（保持原行为——超级用户/控制通道
不受 RLS 约束）；有租户时在显式事务内 set_config(..., true)，事务结束
自动失效，连接归还池后无残留。
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from agentos.infrastructure.postgres.tenant_context import current_tenant_id

if TYPE_CHECKING:
    import asyncpg


@asynccontextmanager
async def tenant_transaction(conn: asyncpg.Connection) -> AsyncIterator[None]:  # type: ignore[type-arg]
    """在显式事务中绑定当前作用域租户；无租户上下文时透传连接。"""
    tenant_id = current_tenant_id()
    if tenant_id is None:
        yield
        return
    async with conn.transaction():
        await conn.execute("SELECT set_config('app.tenant_id', $1, true)", tenant_id)
        yield
