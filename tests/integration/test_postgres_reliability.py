from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg  # type: ignore[import-untyped]
import pytest

from agentos.application.task_service import TaskApplicationService
from agentos.domain.errors import OptimisticLockError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.session import Session
from agentos.domain.task import TaskStatus
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork
from agentos.worker.lease import LeaseExpiredError, LeaseRepository

TENANT = "integration-tenant"


async def _create_session(pool: asyncpg.Pool) -> Session:
    session = Session.create(
        tenant_id=TENANT,
        config={"model_config": {"provider": "integration", "model": "synthetic"}},
        user_id="integration-user",
    )
    async with PostgresUnitOfWork(pool) as uow:
        await uow.sessions.save(session)
        await uow.commit()
    return session


async def _append(
    pool: asyncpg.Pool,
    session: Session,
    event_type: EventType = EventType.USER_MESSAGE,
) -> AgentEvent:
    event = AgentEvent.create(
        tenant_id=TENANT,
        session_id=session.id,
        event_type=event_type,
        payload={"content": "synthetic integration event"},
    )
    async with PostgresUnitOfWork(pool) as uow:
        persisted = await uow.events.append(event)
        await uow.commit()
    return persisted


@pytest.mark.asyncio
async def test_same_session_concurrent_append_gets_unique_sequences(
    postgres_pool: asyncpg.Pool,
) -> None:
    session = await _create_session(postgres_pool)

    persisted = await asyncio.gather(
        _append(postgres_pool, session), _append(postgres_pool, session)
    )

    sequences = [event.sequence for event in persisted]
    assert all(sequence is not None for sequence in sequences)
    assert sorted(sequence for sequence in sequences if sequence is not None) == [1, 2]
    async with PostgresUnitOfWork(postgres_pool) as uow:
        events = await uow.events.load_session_events(session.id, TENANT)
    assert [event.sequence for event in events] == [1, 2]


@pytest.mark.asyncio
async def test_different_sessions_can_append_concurrently(
    postgres_pool: asyncpg.Pool,
) -> None:
    first = await _create_session(postgres_pool)
    second = await _create_session(postgres_pool)

    persisted = await asyncio.gather(_append(postgres_pool, first), _append(postgres_pool, second))

    assert [event.sequence for event in persisted] == [1, 1]


@pytest.mark.asyncio
async def test_event_append_rolls_back_without_commit(postgres_pool: asyncpg.Pool) -> None:
    session = await _create_session(postgres_pool)
    event = AgentEvent.create(
        tenant_id=TENANT,
        session_id=session.id,
        event_type=EventType.USER_MESSAGE,
        payload={"content": "rolled back synthetic event"},
    )

    with pytest.raises(RuntimeError, match="rollback sentinel"):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            await uow.events.append(event)
            raise RuntimeError("rollback sentinel")

    async with PostgresUnitOfWork(postgres_pool) as uow:
        assert await uow.events.load_session_events(session.id, TENANT) == []


@pytest.mark.asyncio
async def test_outbox_claim_is_single_winner(postgres_pool: asyncpg.Pool) -> None:
    session = await _create_session(postgres_pool)
    event = await _append(postgres_pool, session)
    async with PostgresUnitOfWork(postgres_pool) as uow:
        await uow.outbox.publish(
            topic="agentos.events.index",
            payload=event.id.bytes,
            idempotency_key=f"integration:{event.id}",
            tenant_id=TENANT,
        )
        await uow.commit()

    now = datetime.now(UTC)

    async def claim(owner: str) -> int:
        async with PostgresUnitOfWork(postgres_pool) as uow:
            messages = await uow.outbox.claim_pending(
                limit=1,
                lease_owner=owner,
                lease_token=uuid.uuid4(),
                now=now,
                lease_expires_at=now + timedelta(minutes=1),
            )
            await uow.commit()
        return len(messages)

    assert sorted(await asyncio.gather(claim("relay-a"), claim("relay-b"))) == [0, 1]


@pytest.mark.asyncio
async def test_lease_takeover_fences_old_worker(postgres_pool: asyncpg.Pool) -> None:
    repository = LeaseRepository(postgres_pool)
    task_id = uuid.uuid4()
    first = await repository.acquire(task_id=task_id, worker_id="worker-a", ttl_seconds=0)
    await asyncio.sleep(0.05)
    second = await repository.acquire(task_id=task_id, worker_id="worker-b", ttl_seconds=30)

    assert second.fencing_token == first.fencing_token + 1
    with pytest.raises(LeaseExpiredError):
        await repository.assert_current(first)


@pytest.mark.asyncio
async def test_save_fenced_handles_uuid_task_and_text_lease(postgres_pool: asyncpg.Pool) -> None:
    session = await _create_session(postgres_pool)
    task = await TaskApplicationService(PostgresUnitOfWork(postgres_pool)).submit_task(
        tenant_id=TENANT,
        session_id=session.id,
        input_message="synthetic fenced task",
    )
    lease = await LeaseRepository(postgres_pool).acquire(
        task_id=task.id, worker_id="worker-a", ttl_seconds=60
    )
    running = task.with_status(TaskStatus.RUNNING)

    async with PostgresUnitOfWork(postgres_pool) as uow:
        assert not await uow.tasks.save_fenced(
            running, worker_id="worker-b", fencing_token=lease.fencing_token
        )
        assert not await uow.tasks.save_fenced(
            running, worker_id=lease.worker_id, fencing_token=lease.fencing_token + 1
        )
        assert not await uow.tasks.save_fenced(
            running,
            worker_id=lease.worker_id,
            fencing_token=lease.fencing_token,
            expected_status=TaskStatus.RUNNING,
        )
        assert await uow.tasks.save_fenced(
            running,
            worker_id=lease.worker_id,
            fencing_token=lease.fencing_token,
            expected_status=TaskStatus.PENDING,
        )
        await uow.commit()

    completed = running.with_status(TaskStatus.COMPLETED, output_message="fenced output")
    async with PostgresUnitOfWork(postgres_pool) as uow:
        assert await uow.tasks.save_fenced(
            completed, worker_id=lease.worker_id, fencing_token=lease.fencing_token
        )
        await uow.commit()

    async with PostgresUnitOfWork(postgres_pool) as uow:
        saved = await uow.tasks.get(task.id, TENANT)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert saved.output_message == "fenced output"


@pytest.mark.asyncio
async def test_expected_sequence_rejects_stale_writer(postgres_pool: asyncpg.Pool) -> None:
    session = await _create_session(postgres_pool)
    await _append(postgres_pool, session)
    stale = AgentEvent.create(
        tenant_id=TENANT,
        session_id=session.id,
        event_type=EventType.USER_MESSAGE,
        payload={"content": "stale synthetic event"},
    )

    with pytest.raises(OptimisticLockError):
        async with PostgresUnitOfWork(postgres_pool) as uow:
            await uow.events.append(stale, expected_sequence=0)
