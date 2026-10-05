"""SessionApplicationService：Session 管理的应用服务。

规则：
- 只依赖 domain 层实体、domain/ports.py 中的 Port 和 stdlib。
- 业务状态变更必须通过 UnitOfWork 提交，保证原子性。
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from agentos.domain.errors import ConflictError, NotFoundError
from agentos.domain.session import Session, SessionStatus

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class SessionApplicationService:
    """聚合 Session 用例的应用服务。"""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def create_session(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
        agent_version_id: uuid.UUID,
        user_id: str,
        title: str = "",
    ) -> Session:
        """创建 IDLE 状态的新 Session；Agent 和版本须属于当前租户且已发布。"""
        async with self._uow as uow:
            # 校验 Agent 归属
            agent = await uow.agents.get_agent(agent_id, tenant_id)
            if agent is None:
                raise NotFoundError("Agent", str(agent_id))
            # 校验 AgentVersion 归属与发布状态
            version = await uow.agents.get_version(agent_version_id, tenant_id)
            if version is None:
                raise NotFoundError("AgentVersion", str(agent_version_id))
            if version.agent_id != agent_id:
                raise NotFoundError("AgentVersion", str(agent_version_id))
            if not version.published:
                raise ConflictError(
                    f"AgentVersion {agent_version_id} 尚未发布，无法创建 Session"
                )
            session = Session.create(
                tenant_id=tenant_id,
                agent_id=agent_id,
                agent_version_id=agent_version_id,
                user_id=user_id,
                title=title,
            )
            await uow.sessions.save(session)
            await uow.commit()
        return session

    async def get_session(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> Session:
        """查询 Session；不存在或不属于当前租户时抛出 NotFoundError。"""
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
        if session is None:
            raise NotFoundError("Session", str(session_id))
        return session

    async def list_sessions(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """分页列出 Agent 下的 Session，按 created_at 降序。"""
        async with self._uow as uow:
            return await uow.sessions.list_by_agent(
                agent_id, tenant_id, limit=limit, offset=offset
            )

    async def update_session_status(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        status: SessionStatus,
    ) -> Session:
        """变更 Session 状态；终态（ARCHIVED）保护在领域层完成。"""
        async with self._uow as uow:
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            updated = session.with_status(status)
            await uow.sessions.save(updated)
            await uow.commit()
        return updated
