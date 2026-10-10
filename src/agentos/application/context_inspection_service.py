"""上下文调试应用服务。"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agentos.application.context_engine import ContextEngine
from agentos.domain.errors import NotFoundError
from agentos.domain.loop import LoopConfig, ModelMessage

if TYPE_CHECKING:
    from agentos.domain.ports import EventStore, UnitOfWork
    from agentos.domain.session import Session


@dataclass(frozen=True, slots=True)
class ContextInspection:
    """一次只读上下文检查的结果。"""

    session_id: uuid.UUID
    query: str
    messages: tuple[ModelMessage, ...]


class ContextInspectionService:
    """在租户边界内调用正式 ContextEngine 的只读应用服务。"""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        context_engine_factory: Callable[[EventStore], ContextEngine],
    ) -> None:
        self._uow_factory = uow_factory
        self._context_engine_factory = context_engine_factory

    async def get_session(self, *, tenant_id: str, session_id: uuid.UUID) -> Session:
        """读取租户范围内的 Session 配置。"""
        async with self._uow_factory() as uow:
            session = await uow.sessions.get(session_id, tenant_id)
        if session is None:
            raise NotFoundError("Session", str(session_id))
        return session

    async def inspect(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        query: str,
        loop_config: LoopConfig,
    ) -> ContextInspection:
        """只读构造上下文，不调用压缩、不追加事件、不提交事务。"""
        async with self._uow_factory() as uow:
            session = await uow.sessions.get(session_id, tenant_id)
            if session is None:
                raise NotFoundError("Session", str(session_id))
            engine = self._context_engine_factory(uow.events)
            messages = await engine.build_context(
                session_id=session_id,
                tenant_id=tenant_id,
                query=query,
                loop_config=loop_config,
            )
        return ContextInspection(
            session_id=session_id,
            query=query,
            messages=tuple(messages),
        )
