"""SkillService：Skill 的上传、安装（启用）、停用与查询。

与 PluginService 的差异（为什么不是同一套流程换个名字）：
- 安装 Skill 不写 tool_registry、不做 MCP 握手：Skill 的「安装」只是
  状态迁移（DRAFT → ACTIVE），让它可被 Session 引用、可被模型发现。
- Skill 内容（正文 + 资源）在入库时一次写全；不可变版本原则下，
  同名更新走新 version 行，而不是原地覆盖正文。

治理：上传前 ``validate_skill_declaration`` 校验名称、体量与资源路径；
包解析走 ``skill_package``，本服务只接收结构化结果。
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from agentos.application.ports.skill_sync_message import SkillSyncMessage
from agentos.application.skill_governance import (
    MAX_INSTRUCTIONS_CHARS,
    MAX_SKILL_DESCRIPTION_CHARS,
    validate_resource_path,
    validate_skill_declaration,
)
from agentos.application.skill_package import compute_package_hash
from agentos.domain.errors import ConflictError, InvalidArgumentError, NotFoundError
from agentos.domain.skill import Skill, SkillResource, SkillStatus, SkillStatusError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

# 管理接口的平台哨兵租户：平台级 Skill 归 __platform__，租户库只读副本。
PLATFORM_TENANT_ID = "__platform__"


class SkillService:
    """Skill 生命周期管理：上传、审批、启用、停用、查询、资源读取。"""

    def __init__(
        self,
        uow_factory: UowFactory,
        *,
        require_review: bool = False,
        sync_targets_provider: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        # 独立于插件的审核开关：AGENTOS_SKILL_REQUIRE_REVIEW。
        self._require_review = require_review
        # 平台 Skill 传播的目标租户枚举器（API 装配层注入）；None 时平台
        # 写操作不产出同步消息（单库模式/未装配，传播由启动补偿兜底）。
        self._sync_targets_provider = sync_targets_provider

    async def upload_skill(
        self,
        *,
        tenant_id: str,
        name: str,
        display_name: str,
        description: str,
        instructions: str,
        version: str = "1.0.0",
        tool_names: list[str] | None = None,
        resources: list[tuple[str, str]] | None = None,
        content_hash: str = "",
        source: str = "upload",
        created_by: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Skill:
        """上传 Skill（manifest 直传或包解析结果）。

        默认直接 ACTIVE；配置 ``require_review`` 后进入 PENDING_REVIEW，
        需 ``approve_skill`` 才能被 Session 引用。
        """
        validate_skill_declaration(
            name=name,
            description=description,
            instructions=instructions,
            tool_names=tool_names or [],
            resources=resources or [],
        )
        if len(instructions) > MAX_INSTRUCTIONS_CHARS:
            raise InvalidArgumentError("SKILL.md 正文超出长度上限")
        if len(description) > MAX_SKILL_DESCRIPTION_CHARS:
            raise InvalidArgumentError("description 超出长度上限")

        # manifest 直传路径此前不计算包 hash（默认空字符串）；统一两条上传
        # 路径的口径：调用方未显式传 hash 时按完整 manifest 规范化计算。
        if not content_hash:
            content_hash = compute_package_hash(
                name=name,
                version=version,
                display_name=display_name,
                description=description,
                tool_names=tool_names or [],
                instructions=instructions,
                resources=resources or [],
            )

        skill = Skill.create(
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            description=description,
            instructions=instructions,
            content_hash=content_hash,
            tool_names=tool_names or [],
            version=version,
            source=source,
            created_by=created_by,
            active=not self._require_review,
            metadata=metadata or {},
        )
        resource_rows = [
            SkillResource.create(
                skill_id=skill.id,
                tenant_id=tenant_id,
                path=path,
                content=content,
                content_hash=_content_hash(content),
            )
            for path, content in (resources or [])
        ]

        async with self._uow_factory() as uow:
            existing = await uow.skills.get_by_name_version(name, version, tenant_id)
            if existing is not None:
                raise ConflictError(f"Skill {name!r} v{version} 已存在；更新请使用新版本号")
            await uow.skills.save(skill)
            for row in resource_rows:
                await uow.skills.save_resource(row)
            await self._publish_sync_messages(uow, skill, tenant_id, "upload")
            await uow.commit()
        return skill

    async def approve_skill(self, *, skill_id: uuid.UUID, tenant_id: str) -> Skill:
        """审批通过（PENDING_REVIEW → ACTIVE）。"""
        async with self._uow_factory() as uow:
            skill = await uow.skills.get(skill_id, tenant_id)
            if skill is None:
                raise NotFoundError("Skill", str(skill_id))
            try:
                approved = skill.approve()
            except SkillStatusError as exc:
                raise ConflictError(str(exc)) from exc
            await uow.skills.save(approved)
            await self._publish_sync_messages(uow, approved, tenant_id, "approve")
            await uow.commit()
        return approved

    async def install_skill(self, *, skill_id: uuid.UUID, tenant_id: str) -> Skill:
        """安装/启用 Skill（DRAFT/DISABLED → ACTIVE）；不产生任何工具注册。"""
        async with self._uow_factory() as uow:
            skill = await uow.skills.get(skill_id, tenant_id)
            if skill is None:
                raise NotFoundError("Skill", str(skill_id))
            try:
                installed = skill.activate()
            except SkillStatusError as exc:
                raise ConflictError(str(exc)) from exc
            await uow.skills.save(installed)
            await self._publish_sync_messages(uow, installed, tenant_id, "install")
            await uow.commit()
        return installed

    async def uninstall_skill(self, *, skill_id: uuid.UUID, tenant_id: str) -> Skill:
        """停用 Skill（ACTIVE/DRAFT → DISABLED）；停用后不可发现、不可加载。"""
        async with self._uow_factory() as uow:
            skill = await uow.skills.get(skill_id, tenant_id)
            if skill is None:
                raise NotFoundError("Skill", str(skill_id))
            try:
                disabled = skill.disable()
            except SkillStatusError as exc:
                raise ConflictError(str(exc)) from exc
            await uow.skills.save(disabled)
            await self._publish_sync_messages(uow, disabled, tenant_id, "uninstall")
            await uow.commit()
        return disabled

    async def list_skills(
        self,
        *,
        tenant_id: str,
        status: SkillStatus | None = None,
    ) -> list[Skill]:
        """列出租户下（含平台）的 Skill。"""
        async with self._uow_factory() as uow:
            return await uow.skills.list_by_tenant(tenant_id, status=status)

    async def get_skill(self, *, skill_id: uuid.UUID, tenant_id: str) -> Skill:
        """查询单个 Skill。"""
        async with self._uow_factory() as uow:
            skill = await uow.skills.get(skill_id, tenant_id)
        if skill is None:
            raise NotFoundError("Skill", str(skill_id))
        return skill

    async def list_resources(self, *, skill_id: uuid.UUID, tenant_id: str) -> list[SkillResource]:
        """列出 Skill 的资源清单。"""
        async with self._uow_factory() as uow:
            return await uow.skills.list_resources(skill_id=skill_id, tenant_id=tenant_id)

    async def read_resource(
        self,
        *,
        skill_id: uuid.UUID,
        path: str,
        tenant_id: str,
    ) -> SkillResource:
        """读取单个资源文件；路径在服务端校验，防穿越。"""
        validate_resource_path(path)
        async with self._uow_factory() as uow:
            resource = await uow.skills.get_resource(
                skill_id=skill_id, path=path, tenant_id=tenant_id
            )
        if resource is None:
            raise NotFoundError("SkillResource", path)
        return resource

    async def _publish_sync_messages(
        self,
        uow: UnitOfWork,
        skill: Skill,
        tenant_id: str,
        operation: str,
    ) -> None:
        """在同一事务里写 Skill 同步 Outbox 消息（平台作用域写操作）。

        租户作用域的 Skill 只存在于本租户库，无需传播。平台作用域写进
        控制库后必须复制进每个租户库：此前由路由层在 API 进程内直接扇出，
        租户库暂不可用时该租户长期拿旧版本；改走 Outbox 后由 Worker 消费
        重试（3 次后进 DLQ），传播可靠性由消息链保证。
        """
        if tenant_id != PLATFORM_TENANT_ID or self._sync_targets_provider is None:
            return
        targets = await self._sync_targets_provider()
        for target in targets:
            message = SkillSyncMessage(
                tenant_id=tenant_id,
                target_tenant_id=target,
                operation=operation,
                skill_name=skill.name,
                version=skill.version,
            )
            await uow.outbox.publish(
                topic="agentos.skills.sync",
                payload=message.to_bytes(),
                idempotency_key=message.idempotency_key,
                tenant_id=tenant_id,
            )


def _content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()
