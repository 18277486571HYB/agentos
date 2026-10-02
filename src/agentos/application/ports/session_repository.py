"""SessionRepository Port：Session 持久化的抽象接口。

规则：只依赖 stdlib、Domain 类型和 Application 错误；禁止引入任何 ORM、SQL 或基础设施依赖。
"""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.session import Session, SessionStatus


@runtime_checkable
class SessionRepository(Protocol):
    """持久化 Session 的端口接口。"""

    async def create(self, session: Session) -> Session:
        """持久化新 Session，返回带服务端时间戳的实体。"""
        ...

    async def get_by_id(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> Session | None:
        """按租户和 ID 查询 Session；不存在时返回 None。"""
        ...

    async def list_by_agent(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
        status: SessionStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """列出指定 Agent 下的 Session，可按状态过滤；按 created_at 降序。"""
        ...

    async def update_status(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        status: SessionStatus,
    ) -> Session:
        """更新 Session 状态；不存在时抛出 SessionNotFoundError。"""
        ...

    async def update_title(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        title: str,
    ) -> Session:
        """更新 Session 标题；不存在时抛出 SessionNotFoundError。"""
        ...


class SessionNotFoundError(Exception):
    """按 tenant_id + session_id 未找到 Session 时抛出。"""

    def __init__(self, tenant_id: str, session_id: uuid.UUID) -> None:
        super().__init__(f"Session 不存在：tenant={tenant_id} session={session_id}")
        self.tenant_id = tenant_id
        self.session_id = session_id
