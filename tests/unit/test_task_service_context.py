from __future__ import annotations

import uuid

import pytest

from agentos.application.task_service import TaskApplicationService
from agentos.domain.event import EventType
from agentos.domain.session import Session


class _SessionRepository:
    def __init__(self, session: Session) -> None:
        self.session = session

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        if self.session.id == session_id and self.session.tenant_id == tenant_id:
            return self.session
        return None

    async def save(self, session: Session) -> None:
        self.session = session


class _TaskRepository:
    def __init__(self) -> None:
        self.tasks = []

    async def save(self, task: object) -> None:
        self.tasks.append(task)


class _EventRepository:
    def __init__(self) -> None:
        self.events = []

    async def append(self, event: object, **_: object) -> None:
        self.events.append(event)


class _OutboxRepository:
    async def publish(self, **_: object) -> None:
        return None


class _UnitOfWork:
    def __init__(self, session: Session) -> None:
        self.sessions = _SessionRepository(session)
        self.tasks = _TaskRepository()
        self.events = _EventRepository()
        self.outbox = _OutboxRepository()

    async def __aenter__(self) -> _UnitOfWork:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def commit(self) -> None:
        return None


@pytest.mark.asyncio
async def test_submit_task_persists_user_message_for_future_context() -> None:
    session = Session.create(
        tenant_id="tenant-test",
        config={"model_config": {"provider": "test", "model": "test"}},
        user_id="user-test",
    )
    uow = _UnitOfWork(session)

    task = await TaskApplicationService(uow).submit_task(
        tenant_id="tenant-test",
        session_id=session.id,
        input_message="请记住这句话",
    )

    assert [event.event_type for event in uow.events.events] == [
        EventType.TASK_CREATED,
        EventType.USER_MESSAGE,
    ]
    user_event = uow.events.events[-1]
    assert user_event.task_id == task.id
    assert user_event.payload == {"content": "请记住这句话"}
