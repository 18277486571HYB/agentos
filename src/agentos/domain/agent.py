"""Agent 和 AgentVersion 领域实体：平台核心产品单元。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
不变量：
  - Agent.id 和 Agent.tenant_id 在整个生命周期内不变。
  - AgentVersion.agent_id 和 version_number 创建后不变。
  - Agent 进入 ARCHIVED 终态后不可再创建新版本。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any


class AgentStatus(StrEnum):
    """Agent 生命周期状态。"""

    DRAFT = "draft"          # 草稿，尚未发布
    ACTIVE = "active"        # 活跃，可创建 Session
    ARCHIVED = "archived"    # 归档终态，不可再使用


class AgentVersionStatus(StrEnum):
    DRAFT = "draft"
    VALIDATED = "validated"
    PUBLISHED = "published"


_TERMINAL_AGENT_STATUSES: frozenset[AgentStatus] = frozenset({AgentStatus.ARCHIVED})


@dataclass(frozen=True, slots=True)
class Agent:
    """Agent 实体：平台最核心的产品对象，定义 Agent 的身份和基本配置。

    Agent 本身不绑定具体模型或工具列表，
    具体配置由 AgentVersion 承载，支持版本化迭代。
    """

    id: uuid.UUID
    tenant_id: str
    name: str               # 显示名称，如 "视频导演 Agent"
    slug: str               # 租户内唯一短标识，URL 安全
    description: str
    status: AgentStatus
    default_for: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        name: str,
        slug: str,
        description: str = "",
        default_for: str | None = None,
    ) -> Agent:
        """工厂方法：创建 DRAFT 状态的新 Agent。"""
        now = datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            name=name,
            slug=slug,
            description=description,
            status=AgentStatus.DRAFT,
            default_for=default_for,
            created_at=now,
            updated_at=now,
        )

    def with_status(self, status: AgentStatus) -> Agent:
        """返回更新了状态的新不可变实体。

        进入 ARCHIVED 终态后再次调用时抛出 AgentAlreadyArchivedError。
        """
        if self.is_terminal:
            raise AgentAlreadyArchivedError(
                f"Agent {self.id}（{self.slug}）已处于 ARCHIVED 终态，不可再次迁移"
            )
        return Agent(
            id=self.id,
            tenant_id=self.tenant_id,
            name=self.name,
            slug=self.slug,
            description=self.description,
            status=status,
            default_for=self.default_for,
            created_at=self.created_at,
            updated_at=datetime.now(UTC),
        )

    @property
    def is_terminal(self) -> bool:
        """是否已进入终态（ARCHIVED）。"""
        return self.status in _TERMINAL_AGENT_STATUSES


@dataclass(frozen=True, slots=True)
class AgentVersion:
    """AgentVersion：Agent 的可执行快照，包含完整运行配置。

    Session 创建时绑定具体版本，保证旧 Session 行为不受新版本影响。
    一旦发布（published=True），配置内容不得修改（通过创建新版本迭代）。
    """

    id: uuid.UUID
    agent_id: uuid.UUID
    tenant_id: str
    version_number: int       # 从 1 开始单调递增，同一 agent 内唯一
    instructions: str         # 系统提示词 / Agent 行为指令
    model_config: dict[str, Any]   # 模型配置，如 {"provider": "openai", "model": "gpt-4o"}
    tool_names: tuple[str, ...]    # 授权工具名称列表，如 ("script.read", "video.generate")
    skill_names: tuple[str, ...]   # 授权 Skill 名称列表
    permission_policy: dict[str, Any]
    memory_config: dict[str, Any]
    runtime_policy: dict[str, Any]
    input_schema: dict[str, Any]
    output_schema: dict[str, Any]
    metadata: dict[str, Any]
    published: bool           # True 表示已发布，配置不可修改
    created_at: datetime
    status: AgentVersionStatus = AgentVersionStatus.DRAFT
    published_at: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        agent_id: uuid.UUID,
        tenant_id: str,
        version_number: int,
        instructions: str,
        model_config: dict[str, Any] | None = None,
        tool_names: list[str] | None = None,
        skill_names: list[str] | None = None,
        permission_policy: dict[str, Any] | None = None,
        memory_config: dict[str, Any] | None = None,
        runtime_policy: dict[str, Any] | None = None,
        input_schema: dict[str, Any] | None = None,
        output_schema: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> AgentVersion:
        """工厂方法：创建未发布的新版本。"""
        return cls(
            id=uuid.uuid4(),
            agent_id=agent_id,
            tenant_id=tenant_id,
            version_number=version_number,
            instructions=instructions,
            model_config=model_config or {},
            tool_names=tuple(tool_names or []),
            skill_names=tuple(skill_names or []),
            permission_policy=permission_policy or {},
            memory_config=memory_config or {},
            runtime_policy=runtime_policy or {},
            input_schema=input_schema or {},
            output_schema=output_schema or {},
            metadata=metadata or {},
            published=False,
            created_at=datetime.now(UTC),
        )

    def validation_errors(self, available_tools: set[str] | None = None) -> list[str]:
        errors: list[str] = []
        if not self.instructions.strip():
            errors.append("instructions 不能为空")
        if not self.model_config.get("provider"):
            errors.append("model_config.provider 不能为空")
        if not self.model_config.get("model"):
            errors.append("model_config.model 不能为空")
        if available_tools is not None:
            errors.extend(
                f"工具不存在: {name}"
                for name in self.tool_names
                if name not in available_tools
            )
        max_steps = self.runtime_policy.get("max_steps", 20)
        if not isinstance(max_steps, int) or max_steps <= 0:
            errors.append("runtime_policy.max_steps 必须大于 0")
        return errors

    def mark_validated(self) -> AgentVersion:
        if self.published:
            return self
        return AgentVersion(
            id=self.id, agent_id=self.agent_id, tenant_id=self.tenant_id,
            version_number=self.version_number, instructions=self.instructions,
            model_config=self.model_config, tool_names=self.tool_names,
            skill_names=self.skill_names, permission_policy=self.permission_policy,
            memory_config=self.memory_config, runtime_policy=self.runtime_policy,
            input_schema=self.input_schema, output_schema=self.output_schema,
            metadata=self.metadata, published=False, created_at=self.created_at,
            status=AgentVersionStatus.VALIDATED,
        )

    def publish(self) -> AgentVersion:
        """将版本标记为已发布，返回新不可变实体。

        已发布的版本再次调用时抛出 AgentVersionAlreadyPublishedError。
        """
        if self.published:
            raise AgentVersionAlreadyPublishedError(
                f"AgentVersion {self.id}（v{self.version_number}）已处于发布状态"
            )
        return AgentVersion(
            id=self.id,
            agent_id=self.agent_id,
            tenant_id=self.tenant_id,
            version_number=self.version_number,
            instructions=self.instructions,
            model_config=self.model_config,
            tool_names=self.tool_names,
            skill_names=self.skill_names,
            permission_policy=self.permission_policy,
            memory_config=self.memory_config,
            runtime_policy=self.runtime_policy,
            input_schema=self.input_schema,
            output_schema=self.output_schema,
            metadata=self.metadata,
            published=True,
            created_at=self.created_at,
            status=AgentVersionStatus.PUBLISHED,
            published_at=datetime.now(UTC),
        )

    def unpublish(self) -> AgentVersion:
        return AgentVersion(
            id=self.id, agent_id=self.agent_id, tenant_id=self.tenant_id,
            version_number=self.version_number, instructions=self.instructions,
            model_config=self.model_config, tool_names=self.tool_names,
            skill_names=self.skill_names, permission_policy=self.permission_policy,
            memory_config=self.memory_config, runtime_policy=self.runtime_policy,
            input_schema=self.input_schema, output_schema=self.output_schema,
            metadata=self.metadata, published=False, created_at=self.created_at,
            status=AgentVersionStatus.VALIDATED,
        )


class AgentAlreadyArchivedError(Exception):
    """Agent 已处于 ARCHIVED 终态，再次流转时抛出。"""


class AgentVersionAlreadyPublishedError(Exception):
    """AgentVersion 已发布，不可再次发布时抛出。"""
