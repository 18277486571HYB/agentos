"""Skill 治理与运行时链路的单元测试。

覆盖三条此前只有真库冒烟、没有回归保护的链路：

- 包 hash 口径：完整 manifest（display_name / description / tool_names）
  参与摘要，manifest 直传路径与 zip 解析路径同一口径；
- Session 版本锚定：``resolve_session_skills`` 取最新 ACTIVE 行、
  停用/缺失整体 403、保持请求顺序；
- 同步消息契约：``SkillSyncMessage`` 往返、幂等键稳定、非法操作拒绝；
- 同步 Handler：按 (name, version) 重读快照、缺失即永久错误、单库跳过。
"""

from __future__ import annotations

import io
import zipfile
from datetime import UTC, datetime

import pytest

from agentos.application.ports.skill_sync_message import SkillSyncMessage
from agentos.application.skill_availability import resolve_session_skills
from agentos.application.skill_package import compute_package_hash, parse_skill_package
from agentos.domain.errors import ForbiddenError
from agentos.domain.skill import Skill, SkillStatus
from agentos.worker.skill_sync_handler import SkillSyncHandler, SkillSyncPermanentError


def _make_skill(
    name: str,
    version: str,
    *,
    status: SkillStatus = SkillStatus.ACTIVE,
    created_at: datetime | None = None,
    tenant_id: str = "__platform__",
) -> Skill:
    skill = Skill.create(
        tenant_id=tenant_id,
        name=name,
        display_name=name,
        description="",
        instructions="body",
        content_hash=f"hash-{version}",
        tool_names=[],
        version=version,
    )
    return skill._replace(status=status, created_at=created_at or datetime.now(UTC))


# ── 包 hash 口径 ──────────────────────────────────────────────────────────


def _hash(**overrides: object) -> str:
    kwargs: dict[str, object] = {
        "name": "demo",
        "version": "1.0.0",
        "display_name": "Demo",
        "description": "d",
        "tool_names": ["t1"],
        "instructions": "i",
        "resources": [],
    }
    kwargs.update(overrides)
    return compute_package_hash(**kwargs)  # type: ignore[arg-type]


def test_package_hash_covers_full_manifest() -> None:
    base = _hash()
    # 描述、显示名、工具推荐任一变化都要改变摘要：它是包完整性锚点。
    assert _hash(description="d2") != base
    assert _hash(display_name="Demo2") != base
    assert _hash(tool_names=["t2"]) != base
    assert _hash(instructions="i2") != base
    assert _hash(version="1.0.1") != base
    # 相同内容摘要稳定。
    assert _hash() == base


def test_package_hash_covers_resources_sorted() -> None:
    base = _hash()
    with_resource = _hash(resources=[("references/a.md", "content")])
    assert with_resource != base
    # 资源顺序不影响摘要（内部按 path 排序）。
    assert compute_package_hash(
        name="demo",
        version="1.0.0",
        display_name="Demo",
        description="d",
        tool_names=["t1"],
        instructions="i",
        resources=[("references/a.md", "content"), ("b.md", "x")],
    ) == compute_package_hash(
        name="demo",
        version="1.0.0",
        display_name="Demo",
        description="d",
        tool_names=["t1"],
        instructions="i",
        resources=[("b.md", "x"), ("references/a.md", "content")],
    )


def _zip_bytes(frontmatter: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("demo/SKILL.md", f"---\n{frontmatter}\n---\nbody")
    return buf.getvalue()


def test_zip_parse_hash_differs_when_description_changes() -> None:
    p1 = parse_skill_package(_zip_bytes("name: demo\ndescription: d1"))
    p2 = parse_skill_package(_zip_bytes("name: demo\ndescription: d2"))
    assert p1.content_hash != p2.content_hash
    assert p1.content_hash == compute_package_hash(
        name="demo",
        version="1.0.0",
        display_name="demo",
        description="d1",
        tool_names=[],
        instructions="body",
        resources=[],
    )


# ── Session 版本锚定 ──────────────────────────────────────────────────────


class _FakeSkillsRepo:
    def __init__(self, skills: list[Skill]) -> None:
        self._skills = skills

    async def list_by_tenant(
        self, _tenant_id: str, *, status: object = None, names: list[str] | None = None
    ) -> list[Skill]:
        return [s for s in self._skills if names is None or s.name in names]


class _FakeUow:
    def __init__(self, skills: list[Skill]) -> None:
        self.skills = _FakeSkillsRepo(skills)

    async def __aenter__(self) -> _FakeUow:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


@pytest.mark.asyncio
async def test_resolve_anchors_latest_active_version() -> None:
    older = datetime(2026, 12, 1, tzinfo=UTC)
    newer = datetime(2026, 12, 5, tzinfo=UTC)
    skills = [
        _make_skill("sql-opt", "1.1.0", created_at=newer),
        _make_skill("sql-opt", "1.0.0", created_at=older),
    ]
    result = await resolve_session_skills(
        _FakeUow(skills), tenant_id="chatmov-primary", skill_names=["sql-opt"]
    )
    assert result == [{"name": "sql-opt", "version": "1.1.0", "content_hash": "hash-1.1.0"}]


@pytest.mark.asyncio
async def test_resolve_keeps_request_order_and_dedupes() -> None:
    skills = [
        _make_skill("a", "1.0.0"),
        _make_skill("b", "2.0.0"),
    ]
    result = await resolve_session_skills(
        _FakeUow(skills), tenant_id="t", skill_names=["b", "a", "b"]
    )
    assert [item["name"] for item in result] == ["b", "a"]


@pytest.mark.asyncio
async def test_resolve_denies_missing_or_disabled_wholesale() -> None:
    skills = [
        _make_skill("alive", "1.0.0"),
        _make_skill("dead", "1.0.0", status=SkillStatus.DISABLED),
    ]
    with pytest.raises(ForbiddenError):
        await resolve_session_skills(
            _FakeUow(skills), tenant_id="t", skill_names=["alive", "dead", "ghost"]
        )
    # 整体拒绝（ForbiddenError 即可）：alive 虽可用，但任一不可用即全拒，
    # 与 assert_tools_allowed 的整体 403 语义一致。


@pytest.mark.asyncio
async def test_resolve_empty_names_returns_empty() -> None:
    assert await resolve_session_skills(_FakeUow([]), tenant_id="t", skill_names=[]) == []


# ── Skill 同步消息契约 ────────────────────────────────────────────────────


def test_skill_sync_message_roundtrip_and_idempotency_key() -> None:
    message = SkillSyncMessage(
        tenant_id="__platform__",
        target_tenant_id="acme",
        operation="upload",
        skill_name="sql-opt",
        version="1.0.0",
    )
    restored = SkillSyncMessage.from_bytes(message.to_bytes())
    assert restored.tenant_id == message.tenant_id
    assert restored.target_tenant_id == message.target_tenant_id
    assert restored.skill_name == message.skill_name
    assert restored.version == message.version
    assert restored.operation == message.operation
    assert restored.idempotency_key == "skill-sync:__platform__:acme:sql-opt:1.0.0:upload"


def test_skill_sync_message_rejects_invalid_operation() -> None:
    raw = (
        SkillSyncMessage(
            tenant_id="t",
            target_tenant_id="x",
            operation="upload",
            skill_name="s",
            version="1",
        )
        .to_bytes()
        .replace(b'"upload"', b'"explode"')
    )
    with pytest.raises(ValueError):
        SkillSyncMessage.from_bytes(raw)


def test_skill_sync_message_rejects_unknown_schema_version() -> None:
    message = SkillSyncMessage(
        tenant_id="t",
        target_tenant_id="x",
        operation="upload",
        skill_name="s",
        version="1",
    )
    raw = message.to_bytes().replace(b'"schema_version": 1', b'"schema_version": 2')
    with pytest.raises(ValueError):
        SkillSyncMessage.from_bytes(raw)


# ── Skill 同步 Handler ────────────────────────────────────────────────────


class _FakeSync:
    """PlatformSkillSync 的最小假实现：记录调用并返回预置快照。"""

    def __init__(self, snapshot: object) -> None:
        self._snapshot = snapshot
        self.snapshot_calls: list[tuple[str, str]] = []
        self.applied: list[object] = []

    async def snapshot_for(self, *, name: str, version: str) -> object:
        self.snapshot_calls.append((name, version))
        return self._snapshot

    async def apply_snapshot(self, snapshot: object, *, target_tenant_id: str) -> None:
        self.applied.append((snapshot, target_tenant_id))


class _Snapshot:
    def __init__(self, count: int) -> None:
        self.skills = [object()] * count


@pytest.mark.asyncio
async def test_handler_applies_snapshot_to_target_tenant() -> None:
    snapshot = _Snapshot(count=1)
    sync = _FakeSync(snapshot)
    handler = SkillSyncHandler(sync=sync, multi_db_enabled=True)  # type: ignore[arg-type]
    message = SkillSyncMessage(
        tenant_id="__platform__",
        target_tenant_id="acme",
        operation="upload",
        skill_name="sql-opt",
        version="1.0.0",
    )
    await handler.handle(message)
    assert sync.snapshot_calls == [("sql-opt", "1.0.0")]
    assert sync.applied == [(snapshot, "acme")]


@pytest.mark.asyncio
async def test_handler_marks_missing_skill_permanent() -> None:
    sync = _FakeSync(None)
    handler = SkillSyncHandler(sync=sync, multi_db_enabled=True)  # type: ignore[arg-type]
    message = SkillSyncMessage(
        tenant_id="__platform__",
        target_tenant_id="acme",
        operation="upload",
        skill_name="gone",
        version="9.9.9",
    )
    with pytest.raises(SkillSyncPermanentError):
        await handler.handle(message)


@pytest.mark.asyncio
async def test_handler_skips_single_db_mode() -> None:
    sync = _FakeSync(None)
    handler = SkillSyncHandler(sync=sync, multi_db_enabled=False)  # type: ignore[arg-type]
    message = SkillSyncMessage(
        tenant_id="__platform__",
        target_tenant_id="acme",
        operation="upload",
        skill_name="sql-opt",
        version="1.0.0",
    )
    await handler.handle(message)
    assert sync.snapshot_calls == []
    assert sync.applied == []
