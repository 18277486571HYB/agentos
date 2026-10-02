"""AgentRepository Port：Agent 和 AgentVersion 持久化的抽象接口。

规则：只依赖 stdlib、Domain 类型和 Application 错误；禁止引入任何 ORM、SQL 或基础设施依赖。
"""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.agent import Agent, AgentStatus, AgentVersion


@runtime_checkable
class AgentRepository(Protocol):
    """持久化 Agent 和 AgentVersion 的端口接口。"""

    async def create_agent(self, agent: Agent) -> Agent:
        """持久化新 Agent；同一租户内 slug 冲突时抛出 AgentSlugConflictError。"""
        ...

    async def get_agent(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
    ) -> Agent | None:
        """按租户和 ID 查询 Agent；不存在时返回 None。"""
        ...

    async def list_agents(
        self,
        *,
        tenant_id: str,
        status: AgentStatus | None = None,
    ) -> list[Agent]:
        """列出租户下所有 Agent，可按状态过滤；按 created_at 降序返回。"""
        ...

    async def update_agent_status(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
        status: AgentStatus,
    ) -> Agent:
        """更新 Agent 状态；不存在时抛出 AgentNotFoundError。"""
        ...

    async def create_version(self, version: AgentVersion) -> AgentVersion:
        """持久化新 AgentVersion；同一 agent 内 version_number 冲突时抛出 AgentVersionConflictError。"""
        ...

    async def get_version(
        self,
        *,
        tenant_id: str,
        version_id: uuid.UUID,
    ) -> AgentVersion | None:
        """按租户和版本 ID 查询 AgentVersion；不存在时返回 None。"""
        ...

    async def get_latest_published_version(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
    ) -> AgentVersion | None:
        """获取指定 Agent 最新已发布版本；不存在时返回 None。"""
        ...

    async def publish_version(
        self,
        *,
        tenant_id: str,
        version_id: uuid.UUID,
    ) -> AgentVersion:
        """将版本标记为已发布；不存在时抛出 AgentVersionNotFoundError。"""
        ...


class AgentNotFoundError(Exception):
    """按 tenant_id + agent_id 未找到 Agent 时抛出。"""

    def __init__(self, tenant_id: str, agent_id: uuid.UUID) -> None:
        super().__init__(f"Agent 不存在：tenant={tenant_id} agent={agent_id}")
        self.tenant_id = tenant_id
        self.agent_id = agent_id


class AgentSlugConflictError(Exception):
    """同一租户内 Agent slug 已存在时抛出。"""

    def __init__(self, tenant_id: str, slug: str) -> None:
        super().__init__(f"Agent slug 已被占用：tenant={tenant_id} slug={slug}")
        self.tenant_id = tenant_id
        self.slug = slug


class AgentVersionNotFoundError(Exception):
    """按 tenant_id + version_id 未找到 AgentVersion 时抛出。"""

    def __init__(self, tenant_id: str, version_id: uuid.UUID) -> None:
        super().__init__(f"AgentVersion 不存在：tenant={tenant_id} version={version_id}")
        self.tenant_id = tenant_id
        self.version_id = version_id


class AgentVersionConflictError(Exception):
    """同一 Agent 内 version_number 冲突时抛出。"""

    def __init__(self, agent_id: uuid.UUID, version_number: int) -> None:
        super().__init__(f"版本号冲突：agent={agent_id} version={version_number}")
        self.agent_id = agent_id
        self.version_number = version_number
