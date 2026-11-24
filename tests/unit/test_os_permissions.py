"""OS 基座工具授权（两道闸门）的单元测试。

只验证判定与过滤逻辑：真实 SQL 口径由 grant_authorized_names.sql 单一实现，
这里用替身固定「已授权集合」，检查两道闸门是否按预期使用它。
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from agentos.application.session_service import SessionApplicationService
from agentos.application.tool_authorization_service import (
    ToolAuthorizationService,
    assert_tools_allowed,
)
from agentos.domain.errors import ForbiddenError
from agentos.interface.routes.os_permissions import _parse_visibility

# ---------------------------------------------------------------------------
# 替身
# ---------------------------------------------------------------------------


class _FakeToolAuth:
    def __init__(self, allowed: set[str]) -> None:
        self._allowed = allowed
        self.calls: list[tuple[str, str, list[str]]] = []

    async def authorized_names(self, tenant_id: str, user_id: str, names: list[str]) -> set[str]:
        self.calls.append((tenant_id, user_id, list(names)))
        return {name for name in names if name in self._allowed}


class _FakeSessions:
    def __init__(self, session: Any = None) -> None:
        self._session = session
        self.saved: list[Any] = []

    async def get(self, session_id: uuid.UUID, tenant_id: str) -> Any:
        return self._session

    async def save(self, session: Any) -> None:
        self.saved.append(session)


class _FakeTools:
    def __init__(self, tools: list[Any]) -> None:
        self._tools = tools

    async def list_by_names(self, names: list[str], tenant_id: str) -> list[Any]:
        wanted = set(names)
        return [t for t in self._tools if t.name in wanted]


class _FakeUow:
    def __init__(self, *, allowed: set[str], tools: list[Any] | None = None) -> None:
        self.tool_auth = _FakeToolAuth(allowed)
        self.tools = _FakeTools(tools or [])
        self.sessions = _FakeSessions()
        self.committed = 0

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False

    async def commit(self) -> None:
        self.committed += 1


def _tool(name: str, *, status_active: bool = True) -> SimpleNamespace:
    return SimpleNamespace(
        name=name,
        description=f"{name} 的描述",
        schema=SimpleNamespace(input_schema={"type": "object"}),
        is_callable=status_active,
    )


# ---------------------------------------------------------------------------
# 判定口径
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_assert_tools_allowed_passes_when_all_granted() -> None:
    uow = _FakeUow(allowed={"log.read"})
    await assert_tools_allowed(uow, tenant_id="t1", user_id="u1", tool_names=["log.read"])
    assert uow.tool_auth.calls == [("t1", "u1", ["log.read"])]


@pytest.mark.asyncio
async def test_assert_tools_allowed_rejects_whole_list_and_names_denials() -> None:
    """会话闸门不静默裁剪：任一未授权即整体拒绝，并列出具体工具名。"""
    uow = _FakeUow(allowed={"log.read"})
    with pytest.raises(ForbiddenError) as exc:
        await assert_tools_allowed(
            uow, tenant_id="t1", user_id="u1", tool_names=["log.read", "log.purge"]
        )
    assert exc.value.denials == ("log.purge",)
    assert "log.purge" in str(exc.value)
    assert exc.value.source == "tool_authorization"


@pytest.mark.asyncio
async def test_assert_tools_allowed_skips_query_for_empty_list() -> None:
    uow = _FakeUow(allowed=set())
    await assert_tools_allowed(uow, tenant_id="t1", user_id="u1", tool_names=[])
    assert uow.tool_auth.calls == []


@pytest.mark.asyncio
async def test_filter_allowed_is_filter_semantics_not_rejection() -> None:
    """运行时闸门只过滤：未授权的工具从集合中消失，不抛错。"""
    service = ToolAuthorizationService(uow_factory=lambda: _FakeUow(allowed={"log.read"}))
    allowed = await service.filter_allowed(
        tenant_id="t1", user_id="u1", tool_names=["log.read", "log.purge", "log.read"]
    )
    assert allowed == {"log.read"}


# ---------------------------------------------------------------------------
# 闸门 1：会话创建
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_session_rejects_unauthorized_tool_without_saving() -> None:
    uow = _FakeUow(allowed=set())
    service = SessionApplicationService(uow)
    config = {
        "model_config": {"provider": "new-api", "model": "gpt-5.6-sol"},
        "tool_names": ["log.purge"],
    }
    with pytest.raises(ForbiddenError):
        await service.create_session(tenant_id="t1", config=config, user_id="u1")
    assert uow.sessions.saved == []
    assert uow.committed == 0


# ---------------------------------------------------------------------------
# 闸门 2：运行时工具注入
# ---------------------------------------------------------------------------


def _runner(uow: _FakeUow) -> SimpleNamespace:
    """只提供 _load_tool_definitions 需要的 _uow_factory，避免构造整个 Runner。"""
    return SimpleNamespace(_uow_factory=lambda: uow)


@pytest.mark.asyncio
async def test_runtime_gate_drops_tools_revoked_after_session_creation() -> None:
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(
        allowed={"log.read"},
        tools=[_tool("log.read"), _tool("log.purge"), _tool("log.rotate", status_active=False)],
    )
    fake_self = _runner(uow)
    definitions = await PersistentAgentLoop._load_tool_definitions(
        fake_self, tenant_id="t1", user_id="u1", tool_names=["log.read", "log.purge", "log.rotate"]
    )
    assert [d.name for d in definitions] == ["log.read"]
    assert uow.tool_auth.calls == [("t1", "u1", ["log.read", "log.purge", "log.rotate"])]


@pytest.mark.asyncio
async def test_runtime_gate_returns_empty_without_touching_db() -> None:
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"log.read"})
    fake_self = _runner(uow)
    definitions = await PersistentAgentLoop._load_tool_definitions(
        fake_self, tenant_id="t1", user_id="u1", tool_names=[]
    )
    assert definitions == []
    assert uow.tool_auth.calls == []


# ---------------------------------------------------------------------------
# 管理面参数校验
# ---------------------------------------------------------------------------


def test_parse_visibility_accepts_known_values() -> None:
    assert _parse_visibility("public").value == "public"
    assert _parse_visibility("internal").value == "internal"


def test_parse_visibility_rejects_unknown_value() -> None:
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc:
        _parse_visibility("everyone")
    assert exc.value.status_code == 400
