"""RunApplicationService：AgentRun 与 AgentStep 操作的应用服务聚合入口。

规则：
- 只依赖 domain 层实体、RunRepository Port 和各用例类，不引入任何基础设施实现。
- Interface 层通过此服务调用所有 Run/Step 操作，禁止绕过此层直接访问 Repository。
- 此类是用例的聚合，不包含任何业务判断逻辑——判断在各用例内完成。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

from agentos.application.run_repository import RunRepository
from agentos.application.use_cases.create_run import CreateRunCommand, CreateRunUseCase
from agentos.application.use_cases.create_step import CreateStepCommand, CreateStepUseCase
from agentos.application.use_cases.get_run import GetRunQuery, GetRunUseCase
from agentos.application.use_cases.list_steps import ListStepsQuery, ListStepsUseCase
from agentos.application.use_cases.update_run_status import (
    UpdateRunStatusCommand,
    UpdateRunStatusUseCase,
)
from agentos.domain.run import AgentRun, AgentStep, RunStatus


class RunApplicationService:
    """聚合所有 AgentRun 与 AgentStep 用例的应用服务。

    Interface 层只需持有此服务即可完成所有 Run/Step 操作，无需单独引用各用例类。
    每次调用创建一次性的用例实例，保证无状态、线程安全。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    # ------------------------------------------------------------------
    # Run 操作
    # ------------------------------------------------------------------

    async def create_run(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        metadata: dict[str, Any] | None = None,
    ) -> AgentRun:
        """创建一次新的 AgentRun，返回带服务端时间戳的持久化实体。"""
        cmd = CreateRunCommand(
            tenant_id=tenant_id,
            agent_id=agent_id,
            metadata=metadata or {},
        )
        return await CreateRunUseCase(self._repo).execute(cmd)

    async def get_run(self, *, tenant_id: str, run_id: uuid.UUID) -> AgentRun:
        """按租户和 run_id 查询 AgentRun；未找到或跨租户时抛出 RunNotFoundError。"""
        query = GetRunQuery(tenant_id=tenant_id, run_id=run_id)
        return await GetRunUseCase(self._repo).execute(query)

    async def update_run_status(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
        new_status: RunStatus,
    ) -> AgentRun:
        """变更 AgentRun 状态；终态保护和租户隔离均在用例内完成。"""
        cmd = UpdateRunStatusCommand(
            tenant_id=tenant_id,
            run_id=run_id,
            new_status=new_status,
        )
        return await UpdateRunStatusUseCase(self._repo).execute(cmd)

    # ------------------------------------------------------------------
    # Step 操作
    # ------------------------------------------------------------------

    async def create_step(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
        step_index: int,
        input_data: str | None = None,
    ) -> AgentStep:
        """在指定 AgentRun 下追加步骤；终态 run 不允许追加，抛出 RunNotActiveError。"""
        cmd = CreateStepCommand(
            tenant_id=tenant_id,
            run_id=run_id,
            step_index=step_index,
            input_data=input_data,
        )
        return await CreateStepUseCase(self._repo).execute(cmd)

    async def list_steps(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
    ) -> list[AgentStep]:
        """列出指定 AgentRun 的所有步骤，按 step_index 升序；跨租户访问抛出 RunNotFoundError。"""
        query = ListStepsQuery(tenant_id=tenant_id, run_id=run_id)
        return await ListStepsUseCase(self._repo).execute(query)
