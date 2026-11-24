from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

from agentos.domain.event import AgentEvent
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.session import Session, SessionStatus
from agentos.domain.task import RecoveryClaim, Task, TaskStatus
from agentos.runtime.persistent_agent_loop import (
    PersistentAgentLoop,
    PersistentLoopRequest,
    PersistentLoopResult,
    _LoopCancelled,
)
from agentos.worker.handlers import TaskHandler
from agentos.worker.lease import Lease, LeaseExpiredError
from agentos.worker.message import TaskMessage
from agentos.worker.recovery import RecoveryScanner

TENANT = "tenant-failure-test"


def _new_handler(
    *,
    worker_id: str,
    lease_repo: Any,
    uow_factory: Any,
    loop_runner_factory: Any,
) -> Any:
    return cast(Any, TaskHandler)(
        worker_id=worker_id,
        lease_repo=lease_repo,
        uow_factory=uow_factory,
        loop_runner_factory=loop_runner_factory,
    )


def _new_runner(
    *,
    worker_id: str,
    uow_factory: Any,
    model_gateway: Any,
    tool_executor: Any,
) -> Any:
    return cast(Any, PersistentAgentLoop)(
        uow_factory=uow_factory,
        model_gateway=model_gateway,
        tool_executor=tool_executor,
        worker_id=worker_id,
    )


def test_settings_snapshot_prefers_injected_file_default() -> None:
    """设置解析器缺失时，回落组合根注入的文件默认；未注入时用代码默认。"""
    from agentos.capability.attachment_catalog import DEFAULT_CATALOG
    from agentos.domain.ports_settings import SettingsSnapshot

    injected = SettingsSnapshot(
        max_bytes=4096,
        allowed_extensions=frozenset({"txt"}),
        native_images_enabled=False,
    )
    runner = cast(
        Any,
        PersistentAgentLoop(
            uow_factory=object(),
            model_gateway=object(),
            tool_executor=object(),
            worker_id="w",
            default_settings=injected,
        ),
    )
    assert runner._settings_snapshot() is injected

    # 未注入时回落到代码默认：Catalog 全集、开启原生图片。
    bare = _new_runner(
        worker_id="w", uow_factory=object(), model_gateway=object(), tool_executor=object()
    )
    fallback = bare._settings_snapshot()
    assert fallback.allowed_extensions == DEFAULT_CATALOG.extensions()
    assert fallback.native_images_enabled is True


class _LeaseRepository:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error

    async def assert_current(self, _lease: Lease) -> None:
        if self.error is not None:
            raise self.error

    async def acquire(self, **_: object) -> Lease:
        now = datetime.now(UTC)
        return Lease(
            task_id=uuid.uuid4(),
            worker_id="worker",
            fencing_token=1,
            acquired_at=now,
            expires_at=now + timedelta(seconds=60),
        )

    async def release(self, **_: object) -> None:
        return None


class _Tasks:
    def __init__(self, task: Task) -> None:
        self.task = task
        self.saved: list[Task] = []

    async def get(self, task_id: uuid.UUID, tenant_id: str) -> Task | None:
        if self.task.id == task_id and self.task.tenant_id == tenant_id:
            return self.task
        return None

    async def save(self, task: Task) -> None:
        self.saved.append(task)
        self.task = task

    async def save_fenced(self, task: Task, **_: object) -> bool:
        await self.save(task)
        return True


class _Sessions:
    def __init__(self, session: Session) -> None:
        self.session = session

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        if self.session.id == session_id and self.session.tenant_id == tenant_id:
            return self.session
        return None

    async def get_for_update(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        return await self.get(session_id, tenant_id)

    async def save(self, session: Session) -> None:
        self.session = session


class _Events:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.events: list[AgentEvent] = []

    async def append(self, event: AgentEvent, **_: object) -> AgentEvent:
        if self.error is not None:
            raise self.error
        self.events.append(event)
        return event.with_sequence(len(self.events))


class _Outbox:
    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    async def publish(self, **kwargs: object) -> None:
        self.messages.append(kwargs)


class _HandlerUow:
    def __init__(
        self,
        session: Session,
        task: Task,
        *,
        events: _Events | None = None,
        recover_result: Task | None = None,
    ) -> None:
        self.sessions = _Sessions(session)
        self.tasks = _Tasks(task)
        self.events = events or _Events()
        self.outbox = _Outbox()
        self.recover_result = recover_result
        self.lease_error: Exception | None = None
        self.committed = False

    async def __aenter__(self) -> _HandlerUow:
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
        if self.lease_error is not None:
            raise self.lease_error
        return True

    async def commit(self) -> None:
        self.committed = True


class _RunnerStub:
    async def run(self, request: PersistentLoopRequest) -> PersistentLoopResult:
        return PersistentLoopResult(final_output="", steps_executed=0, finish_reason="cancelled")


def _new_task() -> tuple[Session, Task]:
    session = Session.create(
        tenant_id=TENANT,
        config={"model_config": {"provider": "test", "model": "test"}},
        user_id="user",
    ).with_status(SessionStatus.RUNNING)
    task = Task.create(tenant_id=TENANT, session_id=session.id, input_message="input")
    return session, task.with_status(TaskStatus.RUNNING)


def _new_lease(task_id: uuid.UUID) -> Lease:
    now = datetime.now(UTC)
    return Lease(
        task_id=task_id,
        worker_id="worker",
        fencing_token=3,
        acquired_at=now,
        expires_at=now + timedelta(seconds=60),
    )


@pytest.mark.asyncio
async def test_mark_failed_propagates_event_store_failure() -> None:
    session, task = _new_task()
    uow = _HandlerUow(
        session,
        task,
        events=_Events(error=RuntimeError("database unavailable")),
    )
    handler = _new_handler(
        worker_id="worker",
        lease_repo=_LeaseRepository(),
        uow_factory=lambda: uow,
        loop_runner_factory=lambda: _RunnerStub(),
    )

    with pytest.raises(RuntimeError, match="database unavailable"):
        await handler._mark_failed(task.id, TENANT, "model failed")

    assert not uow.committed


@pytest.mark.asyncio
async def test_mark_cancelled_rejects_stale_fencing_token() -> None:
    session, task = _new_task()
    uow = _HandlerUow(session, task)
    uow.lease_error = LeaseExpiredError("stale lease")
    handler = _new_handler(
        worker_id="worker",
        lease_repo=_LeaseRepository(error=LeaseExpiredError("stale lease")),
        uow_factory=lambda: uow,
        loop_runner_factory=lambda: _RunnerStub(),
    )

    with pytest.raises(LeaseExpiredError, match="stale lease"):
        await handler._mark_cancelled(
            task_id=task.id,
            tenant_id=TENANT,
            lease=_new_lease(task.id),
        )

    assert uow.tasks.saved == []
    assert not uow.committed


@pytest.mark.asyncio
async def test_execute_releases_lease_when_initial_fencing_fails() -> None:
    session, task = _new_task()

    class _AcquireThenExpired:
        def __init__(self) -> None:
            self.released: list[dict[str, object]] = []

        async def acquire(self, **_: object) -> Lease:
            return _new_lease(task.id)

        async def assert_current(self, _lease: Lease) -> None:
            raise LeaseExpiredError("lease was taken over")

        async def release(self, **kwargs: object) -> None:
            self.released.append(kwargs)

    leases = _AcquireThenExpired()
    handler = _new_handler(
        worker_id="worker",
        lease_repo=leases,
        uow_factory=lambda: _HandlerUow(session, task),
        loop_runner_factory=lambda: _RunnerStub(),
    )

    await handler.handle(
        TaskMessage.for_execute(
            tenant_id=TENANT,
            task_id=str(task.id),
            session_id=str(session.id),
        )
    )

    assert leases.released == [{"task_id": task.id, "worker_id": "worker", "fencing_token": 3}]
    runner = _new_runner(
        uow_factory=lambda: object(),
        model_gateway=object(),
        tool_executor=object(),
        worker_id="worker",
    )
    cancel_event = asyncio.Event()
    cancelled = asyncio.Event()

    async def long_running() -> str:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return "unreachable"

    pending = asyncio.create_task(runner._await_with_cancel(long_running(), cancel_event))
    await asyncio.sleep(0)
    cancel_event.set()

    with pytest.raises(_LoopCancelled):
        await pending
    assert cancelled.is_set()


@pytest.mark.asyncio
async def test_fencing_failure_blocks_runner_write() -> None:
    runner = _new_runner(
        uow_factory=lambda: object(),
        model_gateway=object(),
        tool_executor=object(),
        worker_id="worker",
    )

    class _LeaseUow:
        async def lock_task_lease(self, **_: object) -> bool:
            return False

    with pytest.raises(RuntimeError, match="fencing"):
        await runner._lock_current_lease(
            cast(Any, _LeaseUow()),
            task_id=uuid.uuid4(),
            lease_worker_id="worker",
            fencing_token=1,
        )


def test_unknown_operation_is_terminal_and_not_retryable() -> None:
    operation = Operation.create(
        operation_id="operation-unknown",
        tenant_id=TENANT,
        category="tool_call.test",
        intent="execute test tool",
    ).mark_unknown(result_summary="timeout")

    assert operation.status == OperationStatus.UNKNOWN
    assert operation.is_terminal
    assert not operation.is_retryable


@pytest.mark.asyncio
async def test_recovery_stale_generation_is_noop() -> None:
    session, task = _new_task()
    uow = _HandlerUow(session, task, recover_result=None)

    async def recover_claimed(
        _task_id: uuid.UUID,
        _tenant_id: str,
        _generation: int,
    ) -> Task | None:
        return None

    uow.tasks.recover_claimed = recover_claimed  # type: ignore[attr-defined]
    handler = _new_handler(
        worker_id="worker",
        lease_repo=_LeaseRepository(),
        uow_factory=lambda: uow,
        loop_runner_factory=lambda: _RunnerStub(),
    )

    await handler.handle(
        TaskMessage.for_recover(
            tenant_id=TENANT,
            task_id=str(task.id),
            reason="expired",
            generation=4,
        )
    )

    assert uow.events.events == []
    assert uow.outbox.messages == []
    assert not uow.committed


@pytest.mark.asyncio
async def test_recovery_scanner_publishes_generation_key() -> None:
    session, task = _new_task()
    outbox = _Outbox()

    class _RecoveryTasks:
        async def claim_stale_for_recovery(self, **_: object) -> list[RecoveryClaim]:
            return [
                RecoveryClaim(
                    task_id=task.id,
                    tenant_id=TENANT,
                    session_id=session.id,
                    generation=9,
                )
            ]

    class _RecoveryOperations:
        async def list_unknown(self, **_: object) -> list[object]:
            return []

    class _RecoveryUow:
        def __init__(self) -> None:
            self.tasks = _RecoveryTasks()
            self.operations = _RecoveryOperations()
            self.outbox = outbox

        async def __aenter__(self) -> _RecoveryUow:
            return self

        async def __aexit__(self, *_: object) -> None:
            return None

        async def commit(self) -> None:
            return None

    scanner = cast(Any, RecoveryScanner)(
        pool=object(),
        uow_factory=lambda: _RecoveryUow(),
    )
    await scanner._recover_stale_tasks()

    assert len(outbox.messages) == 1
    assert outbox.messages[0]["idempotency_key"] == f"recover:{task.id}:9"
