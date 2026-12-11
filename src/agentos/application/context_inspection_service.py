"""上下文调试应用服务。"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agentos.application.context_engine import ContextEngine
from agentos.domain.errors import NotFoundError
from agentos.domain.loop import LoopConfig, ModelMessage
from agentos.domain.model_history import (
    ContextBudgetBreakdown,
    estimate_tokens,
    messages_tokens,
)
from agentos.runtime.tool_search import estimate_tools_tokens, fit_within_budget

if TYPE_CHECKING:
    from agentos.domain.event import AgentEvent
    from agentos.domain.ports import EventStore, UnitOfWork
    from agentos.domain.session import Session


@dataclass(frozen=True, slots=True)
class ContextInspection:
    """一次只读上下文检查的结果（含全口径 Token 预算明细）。"""

    session_id: uuid.UUID
    query: str
    messages: tuple[ModelMessage, ...]
    budget: ContextBudgetBreakdown | None = None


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
            load_active = getattr(uow.events, "load_active_session_events", None)
            load_all = getattr(uow.events, "load_session_events", None)
            events: Sequence[AgentEvent] | None
            if callable(load_active):
                events = list(await load_active(session_id, tenant_id))
            elif callable(load_all):
                events = list(await load_all(session_id, tenant_id))
            else:
                events = None
            tool_names = [
                str(name)
                for name in (session.config.get("tool_names") or [])
                if isinstance(name, str) and name.strip()
            ]
            tools_tokens = 0
            if tool_names:
                tools = await uow.tools.list_by_names(tool_names, tenant_id)
                callable_tools = [tool for tool in tools if tool.is_callable]
                selected, _ = fit_within_budget(
                    callable_tools, loop_config.tool_injection_budget_bytes
                )
                tools_tokens = estimate_tools_tokens(
                    [
                        {
                            "name": tool.name,
                            "description": tool.description,
                            "input_schema": tool.schema.input_schema,
                        }
                        for tool in selected
                    ]
                )
            engine = self._context_engine_factory(uow.events)
            messages = await engine.build_context(
                session_id=session_id,
                tenant_id=tenant_id,
                query=query,
                loop_config=loop_config,
                events=events,
            )
            instructions = str(session.config.get("instructions", "") or "")
            budget = ContextBudgetBreakdown(
                system_tokens=estimate_tokens(instructions),
                tools_tokens=tools_tokens,
                images_tokens=0,
                attachment_note_tokens=0,
                history_tokens=messages_tokens(messages),
                input_budget_tokens=loop_config.context_input_budget_tokens,
            )
        return ContextInspection(
            session_id=session_id,
            query=query,
            messages=tuple(messages),
            budget=budget,
        )
