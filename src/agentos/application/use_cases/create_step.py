"""CreateStepUseCase：在指定 AgentRun 下追加一个 AgentStep。

规则：只依赖 domain 层实体、RunRepository Port 和 stdlib。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from agentos.application.run_repository import RunNotFoundError, RunRepository
from agentos.domain.run import AgentRun, AgentStep


class RunNotActiveError(Exception):
    """向已处于终态的 AgentRun 追加步骤时抛出。"""

    def __init__(self, run_id: uuid.UUID) -> None:
        super().__init__(f"AgentRun {run_id} 已处于终态，无法继续追加步骤")
        self.run_id = run_id


@dataclass(frozen=True, slots=True)
class CreateStepCommand:
    """创建 AgentStep 所需的输入参数。

    tenant_id 由认证层提取，禁止由调用方从请求体传入。
    """

    tenant_id: str
    run_id: uuid.UUID
    step_index: int
    input_data: str | None = None


class CreateStepUseCase:
    """在指定 AgentRun 下追加 AgentStep 的用例。

    职责边界：
    - 先校验父 run 归属和活跃状态，再创建步骤。
    - 不负责认证，tenant_id 由 Interface 层在调用前完成验证。
    - 终态 run 不允许追加新步骤，防止在已完成运行上写入无效历史。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    async def execute(self, command: CreateStepCommand) -> AgentStep:
        """执行创建流程：校验父 run，构造并持久化步骤实体。"""
        # 校验父 run 存在且属于当前租户
        parent: AgentRun | None = await self._repo.get_run(
            tenant_id=command.tenant_id, run_id=command.run_id
        )
        if parent is None:
            raise RunNotFoundError(command.tenant_id, command.run_id)
        # 终态保护：已完成/失败/取消的运行不允许再追加步骤
        if parent.is_terminal:
            raise RunNotActiveError(command.run_id)

        step = AgentStep.create(
            run_id=command.run_id,
            tenant_id=command.tenant_id,
            step_index=command.step_index,
            input_data=command.input_data,
        )
        return await self._repo.create_step(step)
