"""数据库租户上下文：请求/任务级 tenant_id 的进程内作用域。

规则：
- 本模块是 RLS（行级安全）的应用层配合：PostgresUnitOfWork 在事务开始时读取
  当前作用域的 tenant_id，通过 set_config('app.tenant_id', ..., true) 注入
  事务级数据库变量，数据库 RLS 策据此过滤行。
- 未进入任何租户作用域时 current_tenant_id() 返回 None：此时 UoW 不注入
  app.tenant_id，RLS fail-closed（查询不到任何行）。需要跨租户访问的控制
  通道（Outbox/Lease/Recovery/成本对账）必须使用 BYPASSRLS 的控制连接。
- 使用 contextvars 而非线程局部：AgentOS 全部为 asyncio 协程并发，
  contextvar 天然按任务隔离，并发请求互不串扰。
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_current_tenant: ContextVar[str | None] = ContextVar("agentos_db_tenant", default=None)


def current_tenant_id() -> str | None:
    """返回当前作用域的租户 ID；未设置时返回 None（RLS fail-closed）。"""
    return _current_tenant.get()


@contextmanager
def tenant_scope(tenant_id: str) -> Iterator[None]:
    """进入指定租户的数据库作用域；退出时恢复上一级作用域。

    用法：
        with tenant_scope("chatmov-primary"):
            async with uow:   # 事务内自动 SET LOCAL app.tenant_id
                ...
    """
    if not tenant_id or not isinstance(tenant_id, str):
        raise ValueError("tenant_scope 需要**非空字符串**租户 ID")
    token = _current_tenant.set(tenant_id)
    try:
        yield
    finally:
        _current_tenant.reset(token)


def bind_tenant(tenant_id: str) -> None:
    """在当前协程任务上直接绑定租户，不自动恢复。

    供请求级依赖使用（FastAPI 依赖在路由协程内 await，contextvar 随任务
    生死，请求结束即消亡）；需要严格恢复语义时用 tenant_scope。
    """
    if not tenant_id or not isinstance(tenant_id, str):
        raise ValueError("bind_tenant 需要**非空字符串**租户 ID")
    _current_tenant.set(tenant_id)
