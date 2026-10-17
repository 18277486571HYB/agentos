"""TenantManager 创建租户时触发内置数据引导的回归测试。

拆库后平台内置工具只写在控制库；租户库 tool_registry 为空会让该租户
会话的全部工具无法注入（worker 日志「部分工具不存在，跳过注入」）。
因此新建租户必须在注册完成后立即向该租户库引导内置插件/工具。
"""

from __future__ import annotations

import asyncio
from typing import Any

from agentos.application.tenant_manager import TenantManager


class _FakeUow:
    def __init__(self) -> None:
        self.committed = False
        self.tenants = _FakeTenantRepo()

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


class _FakeTenantRepo:
    def __init__(self) -> None:
        self.saved: list[Any] = []

    async def get_by_slug(self, _slug: str) -> None:
        return None

    async def save(self, tenant: Any) -> None:
        self.saved.append(tenant)


class _FakeProvisioner:
    async def provision(self, tenant_id: str) -> str:
        return f"postgresql://u:p@h:5432/agentos_{tenant_id}"


class _RecordingBootstrap:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def bootstrap(self, tenant_id: str) -> None:
        self.calls.append(tenant_id)


def test_create_tenant_bootstraps_new_tenant_db() -> None:
    uow = _FakeUow()
    recorder = _RecordingBootstrap()
    manager = TenantManager(
        uow_factory=lambda: uow,  # type: ignore[arg-type]
        provisioner=_FakeProvisioner(),
        bootstrapper=recorder,
    )
    asyncio.run(manager.create_tenant(slug="tenant-new", name="新租户"))
    assert recorder.calls == ["tenant-new"]


def test_bootstrap_failure_does_not_fail_tenant_creation() -> None:
    class _BrokenBootstrap:
        async def bootstrap(self, tenant_id: str) -> None:
            raise RuntimeError("boot failed")

    manager = TenantManager(
        uow_factory=lambda: _FakeUow(),  # type: ignore[arg-type]
        provisioner=_FakeProvisioner(),
        bootstrapper=_BrokenBootstrap(),
    )
    # 引导失败只记录，不应让已注册的租户创建请求整体失败。
    tenant = asyncio.run(manager.create_tenant(slug="tenant-broken", name="引导失败租户"))
    assert tenant.slug == "tenant-broken"


def test_single_db_mode_skips_bootstrap() -> None:
    recorder = _RecordingBootstrap()
    manager = TenantManager(
        uow_factory=lambda: _FakeUow(),  # type: ignore[arg-type]
        provisioner=None,
        bootstrapper=recorder,
    )
    asyncio.run(manager.create_tenant(slug="tenant-shared", name="单库租户"))
    assert recorder.calls == []
