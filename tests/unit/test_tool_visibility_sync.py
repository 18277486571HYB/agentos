"""内置工具可见范围的跨库传播测试。

分库部署下 ``__platform__`` 行每个库各有一份，只改当前库会让各租户看到
互相矛盾的 public/internal。这里用假连接固定「写了哪些库、写了什么」。
"""

from __future__ import annotations

from typing import Any

import pytest

from agentos.bootstrap.tool_visibility_sync import PlatformToolVisibilitySync
from agentos.domain.tool import ToolVisibility


class _FakePool:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        if self.fail:
            raise RuntimeError("库不可用")
        self.calls.append((sql, args))
        return "UPDATE 1"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, str]]:
        self.calls.append((sql, args))
        return [{"name": "ops.list_events"}, {"name": "ops.get_event"}]


class _FakePoolManager:
    def __init__(self, pools: list[tuple[str, _FakePool]], multi_db: bool = True) -> None:
        self._pools = pools
        self._multi = multi_db

    @property
    def multi_db_enabled(self) -> bool:
        return self._multi

    async def known_tenant_pools(self) -> list[tuple[str, _FakePool]]:
        return list(self._pools)


@pytest.mark.asyncio
async def test_fan_out_writes_every_database() -> None:
    main = _FakePool()
    t1 = _FakePool()
    t2 = _FakePool()
    sync = PlatformToolVisibilitySync(
        main_pool=main,  # type: ignore[arg-type]
        pool_manager=_FakePoolManager([("t1", t1), ("t2", t2)]),  # type: ignore[arg-type]
    )
    applied = await sync.fan_out(tool_name="ops.list_events", visibility=ToolVisibility.INTERNAL)
    assert applied == 3
    assert len(main.calls) == 1 and len(t1.calls) == 1 and len(t2.calls) == 1
    for pool in (main, t1, t2):
        assert pool.calls[0][1] == ("ops.list_events", "internal")


@pytest.mark.asyncio
async def test_fan_out_skips_failed_database_but_keeps_others() -> None:
    """单个库失败不能阻断其它库：可见范围宁可多传播几次（幂等），也不能半途而废。"""
    main = _FakePool()
    broken = _FakePool(fail=True)
    healthy = _FakePool()
    sync = PlatformToolVisibilitySync(
        main_pool=main,  # type: ignore[arg-type]
        pool_manager=_FakePoolManager([("broken", broken), ("ok", healthy)]),  # type: ignore[arg-type]
    )
    applied = await sync.fan_out(tool_name="ops.list_events", visibility=ToolVisibility.INTERNAL)
    assert applied == 2
    assert len(healthy.calls) == 1
    assert broken.calls == []


@pytest.mark.asyncio
async def test_fan_out_is_noop_in_single_database_mode() -> None:
    main = _FakePool()
    sync = PlatformToolVisibilitySync(
        main_pool=main,  # type: ignore[arg-type]
        pool_manager=_FakePoolManager([], multi_db=False),  # type: ignore[arg-type]
    )
    applied = await sync.fan_out(tool_name="ops.list_events", visibility=ToolVisibility.INTERNAL)
    assert applied == 0
    assert main.calls == []


@pytest.mark.asyncio
async def test_apply_to_new_tenant_copies_only_internal_tools() -> None:
    """新库按代码默认值起步（public），只需补回平台已设为 internal 的那些。"""
    main = _FakePool()
    new_pool = _FakePool()
    sync = PlatformToolVisibilitySync(
        main_pool=main,  # type: ignore[arg-type]
        pool_manager=_FakePoolManager([("new", new_pool)]),  # type: ignore[arg-type]
    )
    copied = await sync.apply_to("new", new_pool)  # type: ignore[arg-type]
    assert copied == 2
    names = sorted(call[1][0] for call in new_pool.calls)
    assert names == ["ops.get_event", "ops.list_events"]
    assert all(call[1][1] == "internal" for call in new_pool.calls)
