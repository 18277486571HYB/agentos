from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from agentos.domain.event import AgentEvent
from agentos.domain.session import Session, SessionStatus
from agentos.domain.task import Task, TaskStatus
from agentos.runtime.persistent_agent_loop import PersistentLoopRequest, PersistentLoopResult
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import Lease
from agentos.worker.message import TaskMessage


class _MemoryRepository:
    def __init__(self) -> None:
        self.sessions: dict[uuid.UUID, Session] = {}
        self.tasks: dict[uuid.UUID, Task] = {}
        self.events: list[object] = []

    async def get(self, entity_id: uuid.UUID, tenant_id: str):
        entity = self.sessions.get(entity_id) or self.tasks.get(entity_id)
        if entity is None or entity.tenant_id != tenant_id:
            return None
        return entity

    async def save(self, entity: Session | Task) -> None:
        if isinstance(entity, Session):
            self.sessions[entity.id] = entity
        else:
            self.tasks[entity.id] = entity

    async def append(self, event: object, **_: object) -> None:
        self.events.append(event)


class _MemoryUnitOfWork:
    def __init__(self, repository: _MemoryRepository) -> None:
        self.sessions = _SessionRepository(repository)
        self.tasks = _TaskRepository(repository)
        self.events = _EventRepository(repository)
        self.outbox = _OutboxRepository()

    async def __aenter__(self) -> _MemoryUnitOfWork:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def lock_task_lease(
        self,
        *,
        task_id: uuid.UUID,
        worker_id: str,
        fencing_token: int,
    ) -> bool:
        return True

    async def commit(self) -> None:
        return None


class _SessionRepository:
    def __init__(self, repository: _MemoryRepository) -> None:
        self._repository = repository

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        session = self._repository.sessions.get(session_id)
        return session if session is not None and session.tenant_id == tenant_id else None

    async def get_for_update(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        return await self.get(session_id, tenant_id)

    async def save(self, session: Session) -> None:
        await self._repository.save(session)


class _TaskRepository:
    def __init__(self, repository: _MemoryRepository) -> None:
        self._repository = repository

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> Task | None:
        task = self._repository.tasks.get(task_id)
        return task if task is not None and task.tenant_id == tenant_id else None

    async def save(self, task: Task) -> None:
        await self._repository.save(task)

    async def save_fenced(
        self,
        task: Task,
        *,
        worker_id: str,
        fencing_token: int,
        expected_status: TaskStatus | None = None,
    ) -> bool:
        await self._repository.save(task)
        return True


class _OutboxRepository:
    async def publish(self, **_: object) -> None:
        return None


class _EventRepository:
    def __init__(self, repository: _MemoryRepository) -> None:
        self._repository = repository

    async def append(self, event: object, **_: object) -> AgentEvent:
        assert isinstance(event, AgentEvent)
        persisted = event.with_sequence(len(self._repository.events) + 1)
        self._repository.events.append(persisted)
        return persisted


class _MemoryLeaseRepository:
    async def acquire(self, *, task_id: uuid.UUID, worker_id: str, ttl_seconds: int) -> Lease:
        now = datetime.now(UTC)
        return Lease(
            task_id=task_id,
            worker_id=worker_id,
            fencing_token=1,
            acquired_at=now,
            expires_at=now + timedelta(seconds=ttl_seconds),
        )

    async def assert_current(self, lease: Lease) -> None:
        return None

    async def release(self, **_: object) -> None:
        return None


class _SuccessfulRunner:
    async def run(self, request: PersistentLoopRequest) -> PersistentLoopResult:
        return PersistentLoopResult(
            final_output="真实路径测试输出",
            steps_executed=1,
            finish_reason="stop",
        )


def _new_handler(repository: _MemoryRepository, runner_factory) -> TaskHandler:
    return TaskHandler(
        worker_id="test-worker",
        lease_repo=_MemoryLeaseRepository(),
        uow_factory=lambda: _MemoryUnitOfWork(repository),
        loop_runner_factory=runner_factory,
    )


@pytest.mark.asyncio
async def test_completed_task_releases_session_for_next_task() -> None:
    repository = _MemoryRepository()
    tenant_id = "tenant-test"
    session = Session.create(
        tenant_id=tenant_id,
        config={"model_config": {"provider": "test", "model": "test"}},
        user_id="user-test",
    )
    running_session = session.with_status(SessionStatus.RUNNING)
    task = Task.create(tenant_id=tenant_id, session_id=session.id, input_message="你好")
    repository.sessions[session.id] = running_session
    repository.tasks[task.id] = task

    handler = _new_handler(repository, lambda: _SuccessfulRunner())
    await handler.handle(
        TaskMessage.for_execute(
            tenant_id=tenant_id,
            task_id=str(task.id),
            session_id=str(session.id),
        )
    )

    assert repository.tasks[task.id].status == TaskStatus.COMPLETED
    assert repository.tasks[task.id].output_message == "真实路径测试输出"
    assert repository.sessions[session.id].status == SessionStatus.IDLE


@pytest.mark.asyncio
async def test_failed_task_releases_running_session() -> None:
    repository = _MemoryRepository()
    tenant_id = "tenant-test"
    session = Session.create(
        tenant_id=tenant_id,
        config={"model_config": {"provider": "test", "model": "test"}},
        user_id="user-test",
    ).with_status(SessionStatus.RUNNING)
    task = Task.create(tenant_id=tenant_id, session_id=session.id, input_message="失败")
    repository.sessions[session.id] = session
    repository.tasks[task.id] = task.with_status(TaskStatus.RUNNING)

    handler = _new_handler(repository, lambda: _SuccessfulRunner())
    await handler._mark_failed(task.id, tenant_id, "测试失败")

    assert repository.tasks[task.id].status == TaskStatus.FAILED
    assert repository.sessions[session.id].status == SessionStatus.IDLE


@pytest.mark.asyncio
async def test_cancelled_task_releases_running_session() -> None:
    repository = _MemoryRepository()
    tenant_id = "tenant-test"
    session = Session.create(
        tenant_id=tenant_id,
        config={"model_config": {"provider": "test", "model": "test"}},
        user_id="user-test",
    ).with_status(SessionStatus.RUNNING)
    task = Task.create(tenant_id=tenant_id, session_id=session.id, input_message="取消")
    repository.sessions[session.id] = session
    repository.tasks[task.id] = task.with_status(TaskStatus.RUNNING)

    handler = _new_handler(repository, lambda: _SuccessfulRunner())
    await handler.handle(TaskMessage.for_cancel(tenant_id=tenant_id, task_id=str(task.id)))

    assert repository.tasks[task.id].status == TaskStatus.CANCELLED
    assert repository.sessions[session.id].status == SessionStatus.IDLE
