"""平台级 Skill 向租户库的传播（分库模式）。

与 ``PlatformPluginSync`` 同一问题：平台 Skill 归主 ``__platform__``，写进
控制库；分库后租户库没有这些行，Session 配置校验（``assert_skills_available``）
与 ``skills.search`` 在租户库里查不到平台 Skill，配置直接 403。

把控制库中 ``__platform__`` 归主的 Skill 及其资源幂等复制进每个租户库——
行 id 保持不变，``ON CONFLICT (id) DO UPDATE`` 可重复重放。租户自有 Skill
不参与传播（它们本来就写在租户库）。

触发点：
- API 启动时对每个已知租户库跑一遍（补历史数据）；
- 平台作用域上传 / 审批 / 启停后立即传播；
- 新建租户库时由 ``TenantBuiltinBootstrap`` 调用（无需等重启）。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol, cast

from agentos.domain.skill import Skill, SkillResource
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.postgres.unit_of_work import PostgresUnitOfWork

if TYPE_CHECKING:
    import asyncpg  # type: ignore[import-untyped]

    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)

PLATFORM_TENANT_ID = "__platform__"


class _PoolManagerPort(Protocol):
    @property
    def multi_db_enabled(self) -> bool: ...

    async def pool_for(self, tenant_id: str) -> asyncpg.Pool: ...

    async def known_tenant_pools(self) -> list[tuple[str, asyncpg.Pool]]: ...


class PlatformSkillSync:
    """把控制库的平台 Skill（含资源）复制到租户库；单库模式下是空操作。"""

    def __init__(
        self,
        *,
        source_uow_factory: Callable[[], UnitOfWork],
        pool_manager: _PoolManagerPort,
    ) -> None:
        self._source_uow_factory = source_uow_factory
        self._pool_manager = pool_manager

    async def sync_all(self) -> int:
        """同步到全部已知租户库，返回处理的库数量（单库模式为 0）。"""
        if not self._pool_manager.multi_db_enabled:
            return 0
        snapshot = await self._snapshot()
        if not snapshot.skills:
            return 0
        entries = await self._pool_manager.known_tenant_pools()
        for tenant_id, pool in entries:
            try:
                await self._apply(pool, snapshot)
            except Exception:
                LOGGER.exception(
                    "平台 Skill 传播失败（租户库跳过）", extra={"tenant_id": tenant_id}
                )
        return len(entries)

    async def sync_to(self, tenant_id: str) -> None:
        """同步到指定租户库（新建租户时即时传播）。"""
        if not self._pool_manager.multi_db_enabled:
            return
        snapshot = await self._snapshot()
        if not snapshot.skills:
            return
        pool = await self._pool_manager.pool_for(tenant_id)
        await self._apply(pool, snapshot)
        LOGGER.info(
            "平台 Skill 已传播到租户库：%d 个 Skill",
            len(snapshot.skills),
            extra={"tenant_id": tenant_id},
        )

    async def snapshot_for(self, *, name: str, version: str) -> _Snapshot | None:
        """按 (name, version) 从控制库读取单个 Skill 快照（同步消息消费用）。

        找不到返回 None——消息引用了已删除的 Skill，消费方应按不可重试处理。
        """
        if not self._pool_manager.multi_db_enabled:
            return None
        uow = self._source_uow_factory()
        with tenant_scope(PLATFORM_TENANT_ID):
            async with uow as u:
                skill = await u.skills.get_by_name_version(name, version, PLATFORM_TENANT_ID)
                if skill is None:
                    return None
                resources = await u.skills.list_resources(
                    skill_id=skill.id, tenant_id=PLATFORM_TENANT_ID
                )
                snapshot = _Snapshot()
                snapshot.skills.append((skill, resources))
        return snapshot

    async def apply_snapshot(self, snapshot: _Snapshot, *, target_tenant_id: str) -> None:
        """把快照写入指定租户库（同步消息消费用）。"""
        pool = await self._pool_manager.pool_for(target_tenant_id)
        await self._apply(pool, snapshot)

    async def _snapshot(self) -> _Snapshot:
        """读取控制库中平台归主的 Skill 及其资源。"""
        uow = self._source_uow_factory()
        with tenant_scope(PLATFORM_TENANT_ID):
            async with uow as u:
                skills = await u.skills.list_by_tenant(PLATFORM_TENANT_ID)
                snapshot = _Snapshot()
                for skill in skills:
                    resources = await u.skills.list_resources(
                        skill_id=skill.id, tenant_id=PLATFORM_TENANT_ID
                    )
                    snapshot.skills.append((skill, resources))
        return snapshot

    async def _apply(self, pool: asyncpg.Pool, snapshot: _Snapshot) -> None:
        uow = PostgresUnitOfWork(pool)
        with tenant_scope(PLATFORM_TENANT_ID):
            async with uow as u:
                await _apply_uow(cast(_UowPort, u), snapshot)


async def _apply_uow(uow: _UowPort, snapshot: _Snapshot) -> None:
    """把快照写入一个库（事务内）；拆出来便于用假 UoW 做单测。"""
    for skill, resources in snapshot.skills:
        await uow.skills.save(skill)
        # 资源与 Skill 同库同事务写：先清后写保证与控制库一致（幂等重放）。
        await uow.skills.delete_resources(skill_id=skill.id, tenant_id=skill.tenant_id)
        for resource in resources:
            await uow.skills.save_resource(resource)
    await uow.commit()


class _SkillRepoPort(Protocol):
    async def get_by_name_version(
        self, name: str, version: str, tenant_id: str
    ) -> Skill | None: ...

    async def save(self, skill: Skill) -> None: ...

    async def list_resources(self, *, skill_id: object, tenant_id: str) -> list[SkillResource]: ...

    async def save_resource(self, resource: SkillResource) -> None: ...

    async def delete_resources(self, *, skill_id: object, tenant_id: str) -> None: ...


class _UowPort(Protocol):
    skills: _SkillRepoPort

    async def commit(self) -> None: ...


class _Snapshot:
    """一次读取的结果：Skill + 其资源，供多个租户库复用。"""

    __slots__ = ("skills",)

    def __init__(self) -> None:
        self.skills: list[tuple[Skill, list[SkillResource]]] = []
