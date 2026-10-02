"""UpdateRunStatusUseCase：变更 AgentRun 的生命周期状态。

规则：只依赖 domain 层实体、RunRepository Port 和 stdlib。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.domain.run import AgentRun, RunStatus


# 终态一旦设置，不允许再迁移——用于防御性校验
_TERMINAL_STATUSES: frozenset[RunStatus] = frozenset(
    {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}
)


class RunAlreadyTerminalError(Exception):
    """尝试修改已处于终态的 AgentRun 时抛出。"""

    def __init__(self, run_id: uuid.UUID, current_status: RunStatus) -> None:
        super().__init__(
            f"AgentRun {run_id} 已处于终态 {current_status}，不允许再次迁移状态"
        )
        self.run_id = run_id
        self.current_status = current_status


@dataclass(frozen=True, slots=True)
class UpdateRunStatusCommand:
    """更新 AgentRun 状态所需的输入参数。

    tenant_id 由认证层提取，用于强制租户隔离。
    """

    tenant_id: str
    run_id: uuid.UUID
    new_status: RunStatus


class UpdateRunStatusUseCase:
    """变更 AgentRun 生命周期状态的用例。

    职责边界：
    - 先校验当前状态是否可迁移（终态保护），再委托给 Repository 更新。
    - 不负责认证，tenant_id 必须由 Interface 层在调用前完成验证。
    - 跨租户访问或不存在的 run 抛出 RunNotFoundError。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    async def execute(self, command: UpdateRunStatusCommand) -> AgentRun:
        """执行状态迁移；终态保护和租户隔离均在此层完成。"""
        # 先查询当前状态，执行终态保护
        current = await self._repo.get_run(
            tenant_id=command.tenant_id, run_id=command.run_id
        )
        if current is None:
            raise RunNotFoundError(command.tenant_id, command.run_id)
        if current.status in _TERMINAL_STATUSES:
            raise RunAlreadyTerminalError(command.run_id, current.status)

        return await self._repo.update_run_status(
            tenant_id=command.tenant_id,
            run_id=command.run_id,
            status=command.new_status,
        )
