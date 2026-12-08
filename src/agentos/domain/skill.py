"""Skill 领域实体：可被 Agent 动态发现与加载的专业知识包。

与 Plugin 的区别（为什么不是同一张表的另一种状态）：
- Plugin 安装后把工具写进 tool_registry，是「执行能力」的提供者；
- Skill 安装后只进入可发现、可加载状态，本身不执行任何代码，
  是「知识与工作流程」的提供者。Skill 可以在 metadata 里声明
  推荐配合的工具，但这只是提示——工具执行权限完全由 Session 的
  tool_names 与 AuthorizedToolExecutor 决定，Skill 不是权限凭证。

不变量：
- id 与 tenant_id 在整个生命周期内不变。
- content_hash 是包内容的 SHA-256 摘要，上传后不可修改。
- 不可变版本：同名 Skill 更新时创建新 version 行，不原地覆盖；
  Task 恢复与 EventStore 重放才能保持确定性。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class SkillStatus(StrEnum):
    """Skill 生命周期状态。

    与 Plugin 的差异：Skill 不启动远程服务、不写 tool_registry，
    因此没有 INSTALLED 状态——「可被加载」即 ACTIVE。
    """

    DRAFT = "draft"  # 草稿：可编辑元数据，不可被 Session 引用
    PENDING_REVIEW = "pending_review"  # 待审核（require_review 开启时的上传初态）
    ACTIVE = "active"  # 可被 Session 配置引用、可被模型发现与加载
    DISABLED = "disabled"  # 停用：不可发现、不可加载，可重新启用回 ACTIVE


class SkillStatusError(Exception):
    """Skill 状态迁移不合法时抛出。"""


@dataclass(frozen=True, slots=True)
class Skill:
    """Skill 实体：专业知识与工作流程的可安装包。"""

    id: uuid.UUID
    tenant_id: str  # "__platform__" 表示平台级 Skill（所有租户可读）
    name: str  # Skill 标识符（小写中划线，如 sql-optimization）
    display_name: str
    description: str  # 供模型发现的轻量描述（一级索引）
    instructions: str  # SKILL.md 正文（二级按需加载）
    tool_names: tuple[str, ...]  # 声明推荐配合的工具；仅提示，不授予任何权限
    version: str
    status: SkillStatus
    content_hash: str  # 包内容 SHA-256，上传后不可变
    source: str  # 来源：upload（手动/包上传）或 platform_sync（平台传播）
    metadata: dict[str, Any]
    created_by: str | None  # 上传者，审计用
    created_at: datetime
    updated_at: datetime

    @property
    def is_loadable(self) -> bool:
        """是否可被 Session 引用与加载：只有 ACTIVE 满足。"""
        return self.status is SkillStatus.ACTIVE

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        name: str,
        display_name: str,
        description: str,
        instructions: str,
        content_hash: str,
        tool_names: list[str] | None = None,
        version: str = "1.0.0",
        source: str = "upload",
        created_by: str | None = None,
        active: bool = True,
        metadata: dict[str, Any] | None = None,
    ) -> Skill:
        """创建 Skill；``active=False`` 进入 PENDING_REVIEW（审核模式）。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            description=description,
            instructions=instructions,
            tool_names=tuple(tool_names or []),
            version=version,
            status=SkillStatus.ACTIVE if active else SkillStatus.PENDING_REVIEW,
            content_hash=content_hash,
            source=source,
            metadata=metadata or {},
            created_by=created_by,
            created_at=now,
            updated_at=now,
        )

    def _replace(self, **changes: Any) -> Skill:
        return Skill(
            id=changes.get("id", self.id),
            tenant_id=changes.get("tenant_id", self.tenant_id),
            name=changes.get("name", self.name),
            display_name=changes.get("display_name", self.display_name),
            description=changes.get("description", self.description),
            instructions=changes.get("instructions", self.instructions),
            tool_names=changes.get("tool_names", self.tool_names),
            version=changes.get("version", self.version),
            status=changes.get("status", self.status),
            content_hash=changes.get("content_hash", self.content_hash),
            source=changes.get("source", self.source),
            metadata=changes.get("metadata", self.metadata),
            created_by=changes.get("created_by", self.created_by),
            created_at=changes.get("created_at", self.created_at),
            updated_at=changes.get("updated_at", self.updated_at),
        )

    def approve(self) -> Skill:
        """审核通过（PENDING_REVIEW → ACTIVE）。"""
        if self.status is not SkillStatus.PENDING_REVIEW:
            raise SkillStatusError(
                f"Skill {self.id} 当前状态为 {self.status}，只有 PENDING_REVIEW 可以审批"
            )
        return self._replace(status=SkillStatus.ACTIVE, updated_at=datetime.now(UTC))

    def activate(self) -> Skill:
        """启用（DRAFT → ACTIVE；DISABLED → ACTIVE 重新启用）。"""
        if self.status not in (SkillStatus.DRAFT, SkillStatus.DISABLED):
            raise SkillStatusError(
                f"Skill {self.id} 当前状态为 {self.status}，只有 DRAFT/DISABLED 可以启用"
            )
        return self._replace(status=SkillStatus.ACTIVE, updated_at=datetime.now(UTC))

    def disable(self) -> Skill:
        """停用（ACTIVE/DRAFT → DISABLED）；停用后不可发现、不可加载。"""
        if self.status is SkillStatus.DISABLED:
            raise SkillStatusError(f"Skill {self.id} 已处于 DISABLED 状态")
        if self.status is SkillStatus.PENDING_REVIEW:
            raise SkillStatusError(f"Skill {self.id} 处于 PENDING_REVIEW，请先审批或保持等待")
        return self._replace(status=SkillStatus.DISABLED, updated_at=datetime.now(UTC))


@dataclass(frozen=True, slots=True)
class SkillResourceMeta:
    """Skill 资源的轻量元数据（不含正文，供目录展示与大文件提示）。"""

    path: str
    char_count: int
    line_count: int
    content_hash: str


@dataclass(frozen=True, slots=True)
class SkillResource:
    """Skill 的附属资源文件（references / assets 等）。

    第一版只存文本内容；``scripts/`` 目录的脚本按资源保存，
    AgentOS 不自动执行。
    """

    id: uuid.UUID
    skill_id: uuid.UUID
    tenant_id: str
    path: str  # 包内相对路径，如 references/mysql-index.md
    content: str
    content_hash: str
    created_at: datetime

    @classmethod
    def create(
        cls,
        *,
        skill_id: uuid.UUID,
        tenant_id: str,
        path: str,
        content: str,
        content_hash: str,
    ) -> SkillResource:
        return cls(
            id=uuid.uuid4(),
            skill_id=skill_id,
            tenant_id=tenant_id,
            path=path,
            content=content,
            content_hash=content_hash,
            created_at=datetime.now(UTC),
        )
