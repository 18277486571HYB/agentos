from __future__ import annotations

import uuid
from typing import Any, cast

import pytest

from agentos.application.context_engine import ContextEngine
from agentos.application.context_inspection_service import ContextInspectionService
from agentos.bootstrap.config import AppConfig
from agentos.console import (
    ConsoleError,
    _ConsoleRuntime,
    _loop_config,
    _open_runtime,
    _parser,
    _run_ask,
)
from agentos.domain.errors import NotFoundError
from agentos.domain.loop import LoopConfig, MessageRole, ModelMessage
from agentos.domain.session import Session
from agentos.domain.task import Task

TENANT = "console-tenant"
SESSION_ID = uuid.uuid4()


class _Sessions:
    def __init__(self, session: Session | None) -> None:
        self.session = session
        self.calls: list[tuple[uuid.UUID, str]] = []

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Session | None:
        self.calls.append((session_id, tenant_id))
        if (
            self.session is not None
            and self.session.id == session_id
            and self.session.tenant_id == tenant_id
        ):
            return self.session
        return None


class _Uow:
    def __init__(self, session: Session | None) -> None:
        self.sessions = _Sessions(session)
        self.events = object()

    async def __aenter__(self) -> _Uow:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None


class _Engine:
    def __init__(self, messages: list[ModelMessage]) -> None:
        self.messages = messages
        self.calls: list[dict[str, object]] = []

    async def build_context(self, **kwargs: object) -> list[ModelMessage]:
        self.calls.append(kwargs)
        return self.messages


def _session() -> Session:
    return Session.create(
        tenant_id=TENANT,
        config={"runtime_policy": {"context_recent_turns": 3}},
        user_id="console-user",
    )


def test_parser_supports_ask_and_context() -> None:
    ask = _parser().parse_args(
        [
            "ask",
            "--tenant-id",
            TENANT,
            "--session-id",
            str(SESSION_ID),
            "--show-context",
            "question",
        ]
    )
    assert ask.command == "ask"
    assert ask.show_context is True
    assert ask.session_id == SESSION_ID

    context = _parser().parse_args(
        [
            "context",
            "--tenant-id",
            TENANT,
            "--session-id",
            str(SESSION_ID),
            "--query",
            "history",
            "--output",
            "json",
        ]
    )
    assert context.command == "context"
    assert context.output == "json"


def test_loop_config_uses_session_policy_and_explicit_overrides() -> None:
    config = AppConfig()
    args = _parser().parse_args(
        [
            "context",
            "--tenant-id",
            TENANT,
            "--session-id",
            str(SESSION_ID),
            "--query",
            "history",
            "--top-k",
            "2",
            "--recent-turns",
            "4",
            "--max-context-chars",
            "2000",
        ]
    )

    loop_config = _loop_config(
        config,
        {"runtime_policy": {"context_recent_turns": 9}},
        args,
    )

    assert loop_config.context_retrieval_top_k == 2
    assert loop_config.context_recent_window == 4
    assert loop_config.max_context_chars == 2000


@pytest.mark.asyncio
async def test_console_runtime_rejects_non_local_environment() -> None:
    with pytest.raises(ConsoleError, match="local 或 test"):
        await _open_runtime(
            AppConfig(environment="production", database_url="postgresql://redacted")
        )


@pytest.mark.asyncio
async def test_context_inspection_is_tenant_scoped_and_read_only() -> None:
    session = _session()
    uow = _Uow(session)
    engine = _Engine([ModelMessage(role=MessageRole.USER, content="hello")])
    service = ContextInspectionService(
        cast(Any, lambda: uow),
        cast(Any, lambda event_store: engine),
    )

    result = await service.inspect(
        tenant_id=TENANT,
        session_id=session.id,
        query="hello",
        loop_config=LoopConfig(),
    )

    assert result.session_id == session.id
    assert result.messages[0].content == "hello"
    assert engine.calls[0]["tenant_id"] == TENANT
    assert engine.calls[0]["session_id"] == session.id

    with pytest.raises(NotFoundError):
        await service.inspect(
            tenant_id="other-tenant",
            session_id=session.id,
            query="hello",
            loop_config=LoopConfig(),
        )
    assert uow.sessions.calls[-1] == (session.id, "other-tenant")


@pytest.mark.asyncio
async def test_ask_show_context_submits_task_then_reads_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session()
    uow = _Uow(session)
    engine = _Engine([ModelMessage(role=MessageRole.USER, content="new question")])
    submitted: list[str] = []

    class _TaskService:
        def __init__(self, _uow: object) -> None:
            pass

        async def submit_task(self, **kwargs: object) -> Task:
            submitted.append(cast(str, kwargs["input_message"]))
            return Task.create(
                tenant_id=TENANT,
                session_id=session.id,
                input_message=cast(str, kwargs["input_message"]),
            )

    monkeypatch.setattr("agentos.console.TaskApplicationService", _TaskService)
    runtime = _ConsoleRuntime(
        pool=cast(Any, object()),
        uow_factory=cast(Any, lambda: uow),
        context_engine_factory=cast(Any, lambda event_store: cast(ContextEngine, engine)),
        grpc_manager=None,
        http_client=None,
        es_client=None,
    )
    args = _parser().parse_args(
        [
            "ask",
            "--tenant-id",
            TENANT,
            "--session-id",
            str(session.id),
            "--show-context",
            "new question",
        ]
    )

    task_result, context = await _run_ask(runtime, AppConfig(), args)

    assert submitted == ["new question"]
    assert task_result["status"] == "pending"
    assert context is not None
    assert context["query"] == "new question"
    assert context["message_count"] == 1


@pytest.mark.asyncio
async def test_runtime_closes_all_long_lived_resources() -> None:
    closed: list[str] = []

    class _Resource:
        def __init__(self, name: str) -> None:
            self.name = name

        async def close(self) -> None:
            closed.append(self.name)

        async def aclose(self) -> None:
            closed.append(self.name)

        async def shutdown(self) -> None:
            closed.append(self.name)

    runtime = _ConsoleRuntime(
        pool=cast(Any, _Resource("pool")),
        uow_factory=cast(Any, lambda: _Uow(_session())),
        context_engine_factory=cast(Any, lambda event_store: cast(ContextEngine, _Engine([]))),
        grpc_manager=cast(Any, _Resource("grpc")),
        http_client=cast(Any, _Resource("http")),
        es_client=cast(Any, _Resource("es")),
    )

    await runtime.close()

    assert closed == ["pool", "es", "http", "grpc"]
