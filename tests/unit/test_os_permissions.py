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
        self.search_calls: list[dict[str, Any]] = []

    async def list_by_names(self, names: list[str], tenant_id: str) -> list[Any]:
        wanted = set(names)
        return [t for t in self._tools if t.name in wanted]

    async def search(
        self,
        tenant_id: str,
        *,
        names: list[str],
        exclude: list[str],
        query: str,
        limit: int,
    ) -> list[Any]:
        self.search_calls.append(
            {
                "tenant_id": tenant_id,
                "names": list(names),
                "exclude": list(exclude),
                "query": query,
                "limit": limit,
            }
        )
        lowered = query.lower()
        return [t for t in self._tools if t.name in names and lowered in t.name.lower()][:limit]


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
    definitions, truncated = await PersistentAgentLoop._load_tool_definitions(
        fake_self, tenant_id="t1", user_id="u1", tool_names=["log.read", "log.purge", "log.rotate"]
    )
    assert [d.name for d in definitions] == ["log.read"]
    assert truncated is False
    assert uow.tool_auth.calls == [("t1", "u1", ["log.read", "log.purge", "log.rotate"])]


@pytest.mark.asyncio
async def test_runtime_gate_returns_empty_without_touching_db() -> None:
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"log.read"})
    fake_self = _runner(uow)
    definitions, truncated = await PersistentAgentLoop._load_tool_definitions(
        fake_self, tenant_id="t1", user_id="u1", tool_names=[]
    )
    assert definitions == []
    assert truncated is False
    assert uow.tool_auth.calls == []


# ---------------------------------------------------------------------------
# 闸门 2 扩展：注入预算与 tools.search
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_tool_injection_truncates_by_budget_and_appends_search() -> None:
    """超出预算时：按配置顺序填满预算，追加 tools.search，返回截断标记。"""
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    # 预算只够装第一个工具（每个定义 > 10 字节）。
    uow = _FakeUow(allowed={"log.read", "log.purge"}, tools=[_tool("log.read"), _tool("log.purge")])
    fake_self = _runner(uow)
    definitions, truncated = await PersistentAgentLoop._load_tool_definitions(
        fake_self,
        tenant_id="t1",
        user_id="u1",
        tool_names=["log.read", "log.purge"],
        budget_bytes=120,
    )
    assert truncated is True
    assert [d.name for d in definitions] == ["log.read", "tools.search"]


@pytest.mark.asyncio
async def test_discovered_tools_injected_even_over_budget() -> None:
    """检索命中的工具无视预算追加注入——模型已经选中它们。"""
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"a", "b", "c"}, tools=[_tool("a"), _tool("b"), _tool("c")])
    fake_self = _runner(uow)
    definitions, truncated = await PersistentAgentLoop._load_tool_definitions(
        fake_self,
        tenant_id="t1",
        user_id="u1",
        tool_names=["a", "b", "c"],
        discovered={"c"},
        budget_bytes=100,  # 只够 a
    )
    assert truncated is True
    assert [d.name for d in definitions] == ["a", "c", "tools.search"]


@pytest.mark.asyncio
async def test_discovered_tools_dedupe_with_selected() -> None:
    """命中集合与预算内集合重叠时不重复注入。"""
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"a", "b"}, tools=[_tool("a"), _tool("b")])
    fake_self = _runner(uow)
    definitions, _ = await PersistentAgentLoop._load_tool_definitions(
        fake_self,
        tenant_id="t1",
        user_id="u1",
        tool_names=["a", "b"],
        discovered={"a"},
        budget_bytes=100,  # 只够 a
    )
    names = [d.name for d in definitions]
    assert names.count("a") == 1


def test_tool_injection_budget_validation() -> None:
    """预算与检索 top_k 走 LoopConfig 的商业级上限校验。"""
    from agentos.domain.loop import LoopConfig

    with pytest.raises(ValueError):
        LoopConfig(tool_injection_budget_bytes=0)
    with pytest.raises(ValueError):
        LoopConfig(tool_search_top_k=0)


def test_runtime_policy_accepts_tool_budget_fields() -> None:
    """runtime_policy 里可以配置预算与 top_k，未知字段依旧拒绝。"""
    from agentos.domain.runtime_policy import RuntimePolicyError, parse_runtime_policy

    config = parse_runtime_policy(
        {"tool_injection_budget_bytes": 8192, "tool_search_top_k": 5}
    )
    assert config.tool_injection_budget_bytes == 8192
    assert config.tool_search_top_k == 5
    with pytest.raises(RuntimePolicyError):
        parse_runtime_policy({"tool_injection_budget": 8192})


@pytest.mark.asyncio
async def test_run_tool_search_scopes_to_authorized_tools() -> None:
    """检索只在「会话范围 ∧ 授权」内进行：未授权工具连候选都不是。"""

    from agentos.domain.loop import ToolCall
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"log.read"}, tools=[_tool("log.read"), _tool("log.purge")])
    loop = PersistentAgentLoop.__new__(PersistentAgentLoop)
    loop._uow_factory = lambda: uow
    call = ToolCall(id="c1", tool_name="tools.search", args={"query": "log"})
    result, discovered = await loop._run_tool_search(
        tool_call=call,
        tenant_id="t1",
        user_id="u1",
        session_tool_names=frozenset({"log.read", "log.purge"}),
        exclude=(),
        limit=8,
        timeout_seconds=5.0,
    )
    assert result.error is None
    assert discovered == ["log.read"]
    assert "log.read" in result.output
    # 授权收窄发生在仓储调用之前：log.purge 从未进入检索范围。
    assert uow.tools.search_calls[0]["names"] == ["log.read"]


@pytest.mark.asyncio
async def test_run_tool_search_rejects_missing_scope() -> None:
    """会话没配范围（底层排障路径）时检索直接拒绝，不退化为全表。"""
    from agentos.domain.loop import ToolCall
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    uow = _FakeUow(allowed={"log.read"})
    loop = PersistentAgentLoop.__new__(PersistentAgentLoop)
    loop._uow_factory = lambda: uow
    call = ToolCall(id="c1", tool_name="tools.search", args={"query": "log"})
    result, discovered = await loop._run_tool_search(
        tool_call=call,
        tenant_id="t1",
        user_id=None,
        session_tool_names=None,
        exclude=(),
        limit=8,
        timeout_seconds=5.0,
    )
    assert discovered == []
    assert "检索不可用" in result.output
    assert uow.tools.search_calls == []


@pytest.mark.asyncio
async def test_load_discovered_tool_names_replays_from_events() -> None:
    """崩溃重放：从 TOOL_RESULT 事件的 discovered_tools 字段重建集合。"""
    from agentos.domain.event import AgentEvent, EventType
    from agentos.runtime.persistent_agent_loop import PersistentAgentLoop

    def _result_event(names: list[str]) -> AgentEvent:
        return AgentEvent.create(
            tenant_id="t1",
            session_id=uuid.uuid4(),
            event_type=EventType.TOOL_RESULT,
            task_id=uuid.uuid4(),
            payload={
                "tool_name": "tools.search",
                "output": "...",
                "discovered_tools": names,
            },
        )

    events = [
        _result_event(["tool.a"]),
        _result_event(["tool.b", "tool.a"]),
        # 无关事件不参与
        AgentEvent.create(
            tenant_id="t1",
            session_id=uuid.uuid4(),
            event_type=EventType.TOOL_RESULT,
            payload={"tool_name": "system.current_time", "output": "..."},
        ),
    ]
    uow = _FakeUow(allowed=set())
    uow.events = SimpleNamespace(
        load_session_events=lambda session_id, tenant_id: _async_value(events)
    )
    loop = PersistentAgentLoop.__new__(PersistentAgentLoop)
    loop._uow_factory = lambda: uow
    discovered = await loop._load_discovered_tool_names(
        session_id=uuid.uuid4(), tenant_id="t1"
    )
    assert discovered == {"tool.a", "tool.b"}


async def _async_value(value: Any) -> Any:
    return value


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
