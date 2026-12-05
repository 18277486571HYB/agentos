"""Skill 内容的读取抽象：Runtime 的 ``skills.load`` / ``skills.read_resource`` 经此访问。

为什么单独一层：第一版内容在数据库（skill_resources 表 + skills.instructions），
但正文与资源的获取路径不应散落在 Loop 里——后续引入对象存储或文件系统时，
换一个实现即可，Runtime 调度代码不动。

规则：
- 本适配器只做「按租户读」，不做授权判定；Session 范围与 ACTIVE 校验
  由 Loop 侧的 skill_search/skill_loader 负责（见 runtime/skill_loader.py）。
- 路径校验在这里复用治理规则，双端设卡。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agentos.application.skill_governance import validate_resource_path
from agentos.domain.errors import NotFoundError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]


@dataclass(frozen=True, slots=True)
class LoadedSkill:
    """一次 Skill 正文加载的结果：内容 + 版本锚点。

    ``content_hash`` 与 ``version`` 会写入 TOOL_RESULT 事件的 payload：
    Task 恢复时据此识别「当时加载的是哪个版本」，已被持久化的加载
    结果不会被 Skill 更新覆盖。
    """

    name: str
    version: str
    display_name: str
    instructions: str
    content_hash: str


@dataclass(frozen=True, slots=True)
class ResourceListing:
    """一个 Skill 的资源清单（不含内容，供模型决定读哪个）。"""

    skill_name: str
    paths: tuple[str, ...]


class DbSkillContentStore:
    """基于 UnitOfWork 的 Skill 内容读取实现（第一版唯一实现）。"""

    def __init__(self, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory

    async def load_instructions_by_name(
        self,
        *,
        name: str,
        tenant_id: str,
        version: str | None = None,
    ) -> LoadedSkill | None:
        """读取 Skill 正文；平台 Skill 一并可读。

        ``version`` 为 None 时取同名最新创建的 ACTIVE 行（旧会话兼容路径）；
        指定版本时按 (name, version) 精确加载——Session 锚定路径，行存在
        即可读（后续被停用不影响已锚定会话，恢复与重放的确定性来源）。
        """
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
        if skill is None:
            return None
        return LoadedSkill(
            name=skill.name,
            version=skill.version,
            display_name=skill.display_name,
            instructions=skill.instructions,
            content_hash=skill.content_hash,
        )

    async def list_resource_paths(
        self,
        *,
        name: str,
        tenant_id: str,
        version: str | None = None,
    ) -> ResourceListing:
        """列出某 Skill 的资源路径清单（模型用它决定 read_resource 的目标）。"""
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
            if skill is None:
                raise NotFoundError("Skill", name)
            resources = await uow.skills.list_resources(skill_id=skill.id, tenant_id=tenant_id)
            return ResourceListing(
                skill_name=skill.name,
                paths=tuple(r.path for r in resources),
            )

    async def read_resource(
        self,
        *,
        name: str,
        path: str,
        tenant_id: str,
        version: str | None = None,
    ) -> tuple[LoadedSkill, str]:
        """读取 Skill 的资源内容；返回（Skill 锚点, 资源文本）。

        路径校验在治理层完成，穿越/绝对路径在这里就拒绝；
        ``version`` 语义与 ``load_instructions_by_name`` 相同；
        找不到 Skill 或资源时抛 NotFoundError。
        """
        validate_resource_path(path)
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
            if skill is None:
                raise NotFoundError("Skill", name)
            resource = await uow.skills.get_resource(
                skill_id=skill.id, path=path, tenant_id=tenant_id
            )
            if resource is None:
                raise NotFoundError("SkillResource", path)
            return (
                LoadedSkill(
                    name=skill.name,
                    version=skill.version,
                    display_name=skill.display_name,
                    instructions=skill.instructions,
                    content_hash=skill.content_hash,
                ),
                resource.content,
            )
