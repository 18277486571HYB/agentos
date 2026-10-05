"""SessionApplicationService：Session 管理的应用服务。

规则：
- 只依赖 domain 层实体、domain/ports.py 中的 Port 和 stdlib。
- 业务状态变更必须通过 UnitOfWork 提交，保证原子性。
"""

from __future__ import annotations

import uuid
from typing import Any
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
        config: dict[str, Any],
        user_id: str,
        title: str = "",
    ) -> Session:
        """创建 IDLE 状态的新通用 Agent Session。"""
        self._validate_config(config)
        async with self._uow as uow:
            session = Session.create(
                tenant_id=tenant_id,
                config=config,
                user_id=user_id,
                title=title,
            )
            await uow.sessions.save(session)
            await uow.commit()
        return session

    @staticmethod
    def _validate_config(config: dict[str, Any]) -> None:
        model = config.get("model_config") or {}
        if not isinstance(model, dict) or not model.get("provider") or not model.get("model"):
            raise ConflictError("config.model_config 必须包含 provider 和 model")
        tools = config.get("tool_names", [])
        if not isinstance(tools, list) or any(not isinstance(name, str) or not name for name in tools):
            raise ConflictError("config.tool_names 必须是非空字符串列表")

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
        limit: int = 50,
        offset: int = 0,
    ) -> list[Session]:
        """分页列出当前租户的 Session，按 created_at 降序。"""
        async with self._uow as uow:
            return await uow.sessions.list_by_tenant(tenant_id, limit=limit, offset=offset)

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
