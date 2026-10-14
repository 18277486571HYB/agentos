"""可变设置（Settings）的单元测试：写入校验、并发、解析顺序与失效。

覆盖三类关注点：
1. 写入校验 —— 值必须是 Catalog 的收紧子集，绝不能借配置扩大平台能力。
2. 乐观并发 —— 版本不匹配时拒绝写入，避免并发覆盖。
3. 解析与失效 —— 租户覆盖 → 全局默认 → 文件默认；变更后缓存失效。

测试用内存桩替代数据库与 Redis：设置的「怎么存」由 PostgresSettingsRepository
的集成测试覆盖，这里只验证应用层与解析层的决策逻辑。
"""

from __future__ import annotations

from typing import Any

import pytest

from agentos.application.settings_registry import (
    ATTACHMENT_MAX_BYTES_CEILING,
    DEFAULT_ATTACHMENT_MAX_BYTES,
    SettingsDefaults,
    SettingsKey,
)
from agentos.application.settings_resolver import CachedSettingsResolver
from agentos.application.settings_service import SettingsApplicationService
from agentos.capability.attachment_catalog import DEFAULT_CATALOG
from agentos.domain.errors import InvalidArgumentError, NotFoundError, OptimisticLockError
from agentos.domain.setting import GLOBAL_TENANT_ID, SettingRecord

TENANT = "tenant-a"


# ── 内存桩：设置仓储 / UnitOfWork / 失效总线 / 解析器记录器 ────────────────


class _MemorySettingsRepo:
    """内存设置仓储；upsert 实现与 SQL 一致的乐观并发语义。"""

    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], SettingRecord] = {}

    def seed(self, tenant_id: str, key: str, value: Any, version: int = 1) -> None:
        self._rows[(tenant_id, key)] = SettingRecord(
            tenant_id=tenant_id, key=key, value=value, version=version, updated_by="seed"
        )

    async def get(self, tenant_id: str, key: str) -> SettingRecord | None:
        return self._rows.get((tenant_id, key))

    async def list_by_tenant(self, tenant_id: str) -> list[SettingRecord]:
        return [r for (tid, _), r in self._rows.items() if tid == tenant_id]

    async def upsert(
        self,
        *,
        tenant_id: str,
        key: str,
        value: Any,
        actor: str,
        expected_version: int | None,
    ) -> SettingRecord:
        current = self._rows.get((tenant_id, key))
        if expected_version is not None and (
            current is None or current.version != expected_version
        ):
            raise OptimisticLockError("Setting", f"{tenant_id}:{key}")
        version = (current.version if current else 0) + 1
        record = SettingRecord(
            tenant_id=tenant_id,
            key=key,
            value=value,
            version=version,
            updated_by=actor,
        )
        self._rows[(tenant_id, key)] = record
        return record


class _FakeUoW:
    """最小 UnitOfWork：只暴露 settings 与事务生命周期。"""

    def __init__(self, repo: _MemorySettingsRepo) -> None:
        self.settings = repo
        self.committed = False

    async def __aenter__(self) -> _FakeUoW:
        return self

    async def __aexit__(self, *_: object) -> bool:
        return False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.committed = False


class _RecordingBus:
    """记录广播的失效总线替身。"""

    def __init__(self) -> None:
        self.published: list[str] = []

    async def publish(self, *, tenant_id: str) -> None:
        self.published.append(tenant_id)

    async def aclose(self) -> None:
        return None


class _RecordingResolver:
    """记录失效调用的解析器替身（供应用服务用例使用）。"""

    def __init__(self) -> None:
        self.invalidated: list[str | None] = []

    def invalidate(self, tenant_id: str | None = None) -> None:
        self.invalidated.append(tenant_id)


def _service(
    repo: _MemorySettingsRepo,
    *,
    bus: _RecordingBus | None = None,
    resolver: Any | None = None,
) -> SettingsApplicationService:
    return SettingsApplicationService(
        uow_factory=lambda: _FakeUoW(repo),
        resolver=resolver if resolver is not None else _RecordingResolver(),
        catalog=DEFAULT_CATALOG,
        invalidation_bus=bus,
    )


# ── 写入校验：Catalog 是上界，配置只能收紧 ────────────────────────────────


@pytest.mark.asyncio
async def test_update_rejects_extension_outside_catalog() -> None:
    repo = _MemorySettingsRepo()
    with pytest.raises(InvalidArgumentError) as excinfo:
        await _service(repo).update_setting(
            tenant_id=TENANT,
            key=SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS,
            value=["docx", "exe"],
            actor="alice",
            expected_version=None,
        )
    # 报错必须指出是「不在 Catalog 中」，让运维明白这是写代码而非改配置。
    assert "Catalog" in str(excinfo.value)
    assert "exe" in str(excinfo.value)
    # 校验失败不得落库。
    assert await repo.list_by_tenant(TENANT) == []


@pytest.mark.asyncio
async def test_update_accepts_catalog_subset_and_normalizes() -> None:
    repo = _MemorySettingsRepo()
    resolved = await _service(repo).update_setting(
        tenant_id=TENANT,
        key=SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS,
        value=[".TXT", "docx", "txt"],
        actor="alice",
        expected_version=None,
    )
    assert resolved.source == "tenant"
    assert resolved.version == 1
    stored = await repo.get(TENANT, SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS)
    assert stored is not None
    # 去重、去点、小写、排序后以列表形式存储。
    assert stored.value == ["docx", "txt"]


@pytest.mark.asyncio
async def test_update_rejects_empty_extension_set_and_out_of_range_bytes() -> None:
    repo = _MemorySettingsRepo()
    service = _service(repo)
    with pytest.raises(InvalidArgumentError):
        await service.update_setting(
            tenant_id=TENANT,
            key=SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS,
            value=[],
            actor="alice",
            expected_version=None,
        )
    with pytest.raises(InvalidArgumentError):
        await service.update_setting(
            tenant_id=TENANT,
            key=SettingsKey.ATTACHMENT_MAX_BYTES,
            value=ATTACHMENT_MAX_BYTES_CEILING + 1,
            actor="alice",
            expected_version=None,
        )
    with pytest.raises(InvalidArgumentError):
        await service.update_setting(
            tenant_id=TENANT,
            key=SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED,
            value="yes",
            actor="alice",
            expected_version=None,
        )


@pytest.mark.asyncio
async def test_update_rejects_unknown_key() -> None:
    with pytest.raises(NotFoundError):
        await _service(_MemorySettingsRepo()).update_setting(
            tenant_id=TENANT,
            key="attachment.upload_dir",
            value="/tmp",
            actor="alice",
            expected_version=None,
        )


# ── 乐观并发：版本不匹配必须拒绝 ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_update_enforces_optimistic_concurrency() -> None:
    repo = _MemorySettingsRepo()
    repo.seed(TENANT, SettingsKey.ATTACHMENT_MAX_BYTES, 1024, version=3)
    service = _service(repo)

    with pytest.raises(OptimisticLockError):
        await service.update_setting(
            tenant_id=TENANT,
            key=SettingsKey.ATTACHMENT_MAX_BYTES,
            value=2048,
            actor="alice",
            expected_version=2,
        )

    # 带上正确版本即可写入，版本自增。
    resolved = await service.update_setting(
        tenant_id=TENANT,
        key=SettingsKey.ATTACHMENT_MAX_BYTES,
        value=2048,
        actor="alice",
        expected_version=3,
    )
    assert resolved.version == 4


# ── 副作用：提交后失效本进程缓存并广播其他进程 ────────────────────────────


@pytest.mark.asyncio
async def test_update_invalidates_local_and_broadcasts_remote() -> None:
    repo = _MemorySettingsRepo()
    bus = _RecordingBus()
    resolver = _RecordingResolver()
    await _service(repo, bus=bus, resolver=resolver).update_setting(
        tenant_id=TENANT,
        key=SettingsKey.ATTACHMENT_MAX_BYTES,
        value=4096,
        actor="alice",
        expected_version=None,
    )
    assert resolver.invalidated == [TENANT]
    assert bus.published == [TENANT]


# ── 解析顺序：租户覆盖 → 全局默认 → Catalog 默认 ──────────────────────────


def _resolver(repo: _MemorySettingsRepo, **kwargs: Any) -> CachedSettingsResolver:
    return CachedSettingsResolver(
        uow_factory=lambda: _FakeUoW(repo), catalog=DEFAULT_CATALOG, **kwargs
    )


@pytest.mark.asyncio
async def test_resolver_falls_back_to_code_defaults() -> None:
    """未注入文件默认（模块级代码默认）时，无库行则用代码默认值。"""
    snapshot = await _resolver(_MemorySettingsRepo()).resolve(TENANT)
    assert snapshot.max_bytes == DEFAULT_ATTACHMENT_MAX_BYTES
    assert snapshot.allowed_extensions == DEFAULT_CATALOG.extensions()
    assert snapshot.native_images_enabled is True


@pytest.mark.asyncio
async def test_resolver_prefers_tenant_then_global() -> None:
    repo = _MemorySettingsRepo()
    repo.seed(GLOBAL_TENANT_ID, SettingsKey.ATTACHMENT_MAX_BYTES, 8 * 1024 * 1024)
    repo.seed(GLOBAL_TENANT_ID, SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED, False)
    # 另一租户只看全局默认，看不到 TENANT 的覆盖。
    other = await _resolver(repo).resolve("tenant-b")
    assert other.max_bytes == 8 * 1024 * 1024
    assert other.native_images_enabled is False

    repo.seed(TENANT, SettingsKey.ATTACHMENT_MAX_BYTES, 2048)
    repo.seed(TENANT, SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS, ["txt"])
    tenant = await _resolver(repo).resolve(TENANT)
    assert tenant.max_bytes == 2048
    assert tenant.allowed_extensions == frozenset({"txt"})
    assert tenant.native_images_enabled is False  # 图片开关仍继承全局默认


@pytest.mark.asyncio
async def test_resolver_tightens_extensions_beyond_catalog() -> None:
    repo = _MemorySettingsRepo()
    # 模拟旧版本/异常写入：存储值含 Catalog 之外的扩展名。
    repo.seed(TENANT, SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS, ["txt", "exe"])
    snapshot = await _resolver(repo).resolve(TENANT)
    assert snapshot.allowed_extensions == frozenset({"txt"})


@pytest.mark.asyncio
async def test_resolver_skips_invalid_stored_value() -> None:
    repo = _MemorySettingsRepo()
    repo.seed(TENANT, SettingsKey.ATTACHMENT_MAX_BYTES, "不是整数")
    snapshot = await _resolver(repo).resolve(TENANT)
    # 非法值不污染结果，回落到 Catalog 默认。
    assert snapshot.max_bytes == DEFAULT_ATTACHMENT_MAX_BYTES


# ── 缓存：命中不查库；失效后重新解析 ──────────────────────────────────────


@pytest.mark.asyncio
async def test_resolver_cache_hits_and_invalidation() -> None:
    repo = _MemorySettingsRepo()
    resolver = _resolver(repo, ttl_seconds=3600.0)
    first = await resolver.resolve(TENANT)
    assert first.max_bytes == DEFAULT_ATTACHMENT_MAX_BYTES

    # 直接改仓储模拟「另一进程改了配置」；未失效时缓存仍返回旧值。
    repo.seed(TENANT, SettingsKey.ATTACHMENT_MAX_BYTES, 1024)
    assert (await resolver.resolve(TENANT)).max_bytes == DEFAULT_ATTACHMENT_MAX_BYTES

    resolver.invalidate(TENANT)
    assert (await resolver.resolve(TENANT)).max_bytes == 1024


# ── 列表：文件默认必须实体化，不能回报 None ────────────────────────────────


@pytest.mark.asyncio
async def test_list_settings_reports_file_default_extensions_not_none() -> None:
    """allowed_extensions 未显式配置时，接口须回报文件默认全集而非 null。

    数据库无对应行时以文件默认（代码默认下即 Catalog 全集）为有效值；若接口回报
    null，客户端会误判为「不允许任何附件」，与运行时行为不一致。
    """
    resolved = await _service(_MemorySettingsRepo()).list_settings(TENANT)
    by_key = {item.key: item for item in resolved}
    extensions = by_key[SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS]
    assert extensions.source == "default"
    assert extensions.version == 0
    assert extensions.value == sorted(DEFAULT_CATALOG.extensions())
    assert extensions.value


@pytest.mark.asyncio
async def test_list_settings_uses_injected_file_defaults() -> None:
    """注入文件默认后，接口回报的 default 来源值来自注入值而非代码常量。"""
    repo = _MemorySettingsRepo()
    descriptors = SettingsDefaults(
        max_bytes=4096,
        allowed_extensions=("docx", "txt"),
        native_images_enabled=False,
    ).descriptors()
    service = SettingsApplicationService(
        uow_factory=lambda: _FakeUoW(repo),
        resolver=_RecordingResolver(),
        catalog=DEFAULT_CATALOG,
        invalidation_bus=None,
        descriptors=descriptors,
    )
    by_key = {item.key: item for item in await service.list_settings(TENANT)}
    max_bytes = by_key[SettingsKey.ATTACHMENT_MAX_BYTES]
    assert max_bytes.source == "default"
    assert max_bytes.value == 4096
    extensions = by_key[SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS]
    assert extensions.value == ["docx", "txt"]
    native = by_key[SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED]
    assert native.value is False


# ── 解析器：注入文件默认后作为「无库行」时的有效值 ─────────────────────────


@pytest.mark.asyncio
async def test_resolver_uses_injected_file_defaults() -> None:
    """无任何库行时，解析器用注入的文件默认，而非写死常量。"""
    descriptors = SettingsDefaults(
        max_bytes=4096,
        allowed_extensions=("txt",),
        native_images_enabled=False,
    ).descriptors()
    snapshot = await _resolver(_MemorySettingsRepo(), descriptors=descriptors).resolve(TENANT)
    assert snapshot.max_bytes == 4096
    assert snapshot.allowed_extensions == frozenset({"txt"})
    assert snapshot.native_images_enabled is False
