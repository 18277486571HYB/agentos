"""ListStepsUseCase：列出指定 AgentRun 下的所有步骤。

规则：只依赖 domain 层实体、RunRepository Port 和 stdlib。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.domain.run import AgentStep


@dataclass(frozen=True, slots=True)
class ListStepsQuery:
    """列出 AgentStep 的参数。

    tenant_id 由认证层提取，用于强制租户隔离；跨租户查询视为不存在。
    """

    tenant_id: str
    run_id: uuid.UUID


class ListStepsUseCase:
    """列出指定 AgentRun 下所有步骤的用例。

    先校验父 run 归属，防止枚举跨租户步骤；返回按 step_index 升序的列表。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    async def execute(self, query: ListStepsQuery) -> list[AgentStep]:
        """执行查询：校验父 run 存在且属于当前租户，再返回步骤列表。"""
        # 校验父 run 归属，防止枚举跨租户步骤（跨租户视为不存在）
        parent = await self._repo.get_run(tenant_id=query.tenant_id, run_id=query.run_id)
        if parent is None:
            raise RunNotFoundError(query.tenant_id, query.run_id)

        return await self._repo.list_steps(tenant_id=query.tenant_id, run_id=query.run_id)
