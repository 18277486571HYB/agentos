"""GetRunUseCase：按 tenant_id + run_id 查询一次 AgentRun。

规则：只依赖 domain 层实体、RunRepository Port 和 stdlib。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.domain.run import AgentRun


@dataclass(frozen=True, slots=True)
class GetRunQuery:
    """查询 AgentRun 的参数。

    tenant_id 由认证层提取，用于强制租户隔离；跨租户查询视为不存在。
    """

    tenant_id: str
    run_id: uuid.UUID


class GetRunUseCase:
    """按租户 + run_id 查询 AgentRun 的用例。

    跨租户访问时抛出 RunNotFoundError，不暴露其他租户的资源存在性。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    async def execute(self, query: GetRunQuery) -> AgentRun:
        """执行查询；未找到或跨租户时抛出 RunNotFoundError。"""
        run = await self._repo.get_run(tenant_id=query.tenant_id, run_id=query.run_id)
        if run is None:
            raise RunNotFoundError(query.tenant_id, query.run_id)
        return run
