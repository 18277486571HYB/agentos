"""AgentApplicationService：Agent 与 AgentVersion 管理的应用服务。

规则：
- 只依赖 domain 层实体、domain/ports.py 中的 Port 和 stdlib。
- 业务状态变更必须通过 UnitOfWork 提交，保证原子性。
- 路由层统一通过此服务操作，禁止直接访问 Repository。
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from agentos.domain.agent import Agent, AgentStatus, AgentVersion
from agentos.domain.errors import ConflictError, NotFoundError

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork


class AgentApplicationService:
    """聚合 Agent 与 AgentVersion 用例的应用服务。

    所有写操作在 UnitOfWork 事务内完成；读操作直接通过 UnitOfWork.agents 端口查询。
    """

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    # ------------------------------------------------------------------
    # Agent 操作
    # ------------------------------------------------------------------

    async def create_agent(
        self,
        *,
        tenant_id: str,
        name: str,
        slug: str,
        description: str = "",
        default_for: str | None = None,
    ) -> Agent:
        """创建 DRAFT 状态的新 Agent；同租户 slug 冲突时抛出 ConflictError。"""
        agent = Agent.create(
            tenant_id=tenant_id,
            name=name,
            slug=slug,
            description=description,
            default_for=default_for,
        )
        async with self._uow as uow:
            try:
                await uow.agents.save_agent(agent)
                await uow.commit()
            except Exception as exc:
                # asyncpg UniqueViolationError 的 constraint name 包含 slug
                if "slug" in str(exc).lower() or "unique" in str(exc).lower():
                    raise ConflictError(
                        f"租户 {tenant_id!r} 下已存在 slug 为 {slug!r} 的 Agent"
                    ) from exc
                raise
        return agent

    async def get_agent(self, *, tenant_id: str, agent_id: uuid.UUID) -> Agent:
        """查询 Agent；不存在或不属于当前租户时抛出 NotFoundError。"""
        async with self._uow as uow:
            agent = await uow.agents.get_agent(agent_id, tenant_id)
        if agent is None:
            raise NotFoundError("Agent", str(agent_id))
        return agent

    async def list_agents(
        self,
        *,
        tenant_id: str,
        status: AgentStatus | None = None,
        default_for: str | None = None,
    ) -> list[Agent]:
        """列出租户下所有 Agent，可按状态和默认用途过滤。"""
        async with self._uow as uow:
            agents = await uow.agents.list_agents(tenant_id=tenant_id, status=status)
        if default_for is not None:
            agents = [agent for agent in agents if agent.default_for == default_for]
        return agents

    async def update_agent_status(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
        status: AgentStatus,
    ) -> Agent:
        """变更 Agent 状态；终态（ARCHIVED）保护和租户隔离均在此方法完成。"""
        async with self._uow as uow:
            agent = await uow.agents.get_agent(agent_id, tenant_id)
            if agent is None:
                raise NotFoundError("Agent", str(agent_id))
            # 领域层 with_status() 在已是终态时抛出 AgentAlreadyArchivedError
            updated = agent.with_status(status)
            await uow.agents.save_agent(updated)
            await uow.commit()
        return updated

    # ------------------------------------------------------------------
    # AgentVersion 操作
    # ------------------------------------------------------------------

    async def create_version(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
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
        """在指定 Agent 下创建未发布版本；Agent 须属于当前租户且未归档。"""
        async with self._uow as uow:
            agent = await uow.agents.get_agent(agent_id, tenant_id)
            if agent is None:
                raise NotFoundError("Agent", str(agent_id))
            if agent.is_terminal:
                raise ConflictError(
                    f"Agent {agent_id} 已归档，无法继续创建新版本"
                )
            # 计算下一个版本号：当前已有版本数 + 1
            existing = await uow.agents.list_versions(agent_id, tenant_id)
            next_number = len(existing) + 1
            version = AgentVersion.create(
                agent_id=agent_id,
                tenant_id=tenant_id,
                version_number=next_number,
                instructions=instructions,
                model_config=model_config,
                tool_names=tool_names,
                skill_names=skill_names,
                permission_policy=permission_policy,
                memory_config=memory_config,
                runtime_policy=runtime_policy,
                input_schema=input_schema,
                output_schema=output_schema,
                metadata=metadata,
            )
            await uow.agents.save_version(version)
            await uow.commit()
        return version

    async def get_version(
        self,
        *,
        tenant_id: str,
        version_id: uuid.UUID,
    ) -> AgentVersion:
        """查询 AgentVersion；不存在或不属于当前租户时抛出 NotFoundError。"""
        async with self._uow as uow:
            version = await uow.agents.get_version(version_id, tenant_id)
        if version is None:
            raise NotFoundError("AgentVersion", str(version_id))
        return version

    async def list_versions(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID,
    ) -> list[AgentVersion]:
        """列出 Agent 的所有版本，按 version_number 升序。"""
        async with self._uow as uow:
            agent = await uow.agents.get_agent(agent_id, tenant_id)
            if agent is None:
                raise NotFoundError("Agent", str(agent_id))
            return await uow.agents.list_versions(agent_id, tenant_id)

    async def publish_version(
        self,
        *,
        tenant_id: str,
        agent_id: uuid.UUID | None = None,
        version_id: uuid.UUID,
    ) -> AgentVersion:
        """发布 AgentVersion，配置锁定不可修改；已发布时抛出 ConflictError。"""
        async with self._uow as uow:
            version = await uow.agents.get_version(version_id, tenant_id)
            if version is None:
                raise NotFoundError("AgentVersion", str(version_id))
            if agent_id is not None and version.agent_id != agent_id:
                raise NotFoundError("AgentVersion", str(version_id))
            if version.published:
                raise ConflictError(
                    f"AgentVersion {version_id}（v{version.version_number}）已发布，不可重复发布"
                )
            available: set[str] | None = None
            if version.tool_names:
                tools = await uow.tools.list_by_names(list(version.tool_names), tenant_id)
                available = {tool.name for tool in tools}
            errors = version.validation_errors(available)
            if errors:
                raise ConflictError("版本校验失败: " + "; ".join(errors))
            published = version.publish()
            await uow.agents.save_version(published)
            await uow.commit()
        return published

    async def validate_version(
        self, *, tenant_id: str, version_id: uuid.UUID
    ) -> tuple[AgentVersion, list[str]]:
        async with self._uow as uow:
            version = await uow.agents.get_version(version_id, tenant_id)
            if version is None:
                raise NotFoundError("AgentVersion", str(version_id))
            available: set[str] | None = None
            if version.tool_names:
                tools = await uow.tools.list_by_names(list(version.tool_names), tenant_id)
                available = {tool.name for tool in tools}
            errors = version.validation_errors(available)
            if errors:
                return version, errors
            validated = version.mark_validated()
            await uow.agents.save_version(validated)
            await uow.commit()
            return validated, []

    async def effective_config(
        self, *, tenant_id: str, agent_id: uuid.UUID, version_id: uuid.UUID
    ) -> dict[str, Any]:
        async with self._uow as uow:
            agent = await uow.agents.get_agent(agent_id, tenant_id)
            version = await uow.agents.get_version(version_id, tenant_id)
        if agent is None:
            raise NotFoundError("Agent", str(agent_id))
        if version is None or version.agent_id != agent_id:
            raise NotFoundError("AgentVersion", str(version_id))
        return {
            "agent": {"id": str(agent.id), "name": agent.name, "slug": agent.slug},
            "version": {
                "id": str(version.id), "versionNumber": version.version_number,
                "published": version.published, "status": version.status,
            },
            "model": version.model_config,
            "instructions": version.instructions,
            "tools": list(version.tool_names),
            "skills": list(version.skill_names),
            "permissions": version.permission_policy,
            "memory": version.memory_config,
            "runtime": version.runtime_policy,
        }
