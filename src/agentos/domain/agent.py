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
    published: bool           # True 表示已发布，配置不可修改
    created_at: datetime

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
            published=False,
            created_at=datetime.now(UTC),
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
            published=True,
            created_at=self.created_at,
        )


class AgentAlreadyArchivedError(Exception):
    """Agent 已处于 ARCHIVED 终态，再次流转时抛出。"""


class AgentVersionAlreadyPublishedError(Exception):
    """AgentVersion 已发布，不可再次发布时抛出。"""
