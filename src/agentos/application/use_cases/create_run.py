"""CreateRunUseCase：创建一次新的 AgentRun。

规则：只依赖 domain 层实体、RunRepository Port 和 stdlib。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from agentos.application.run_repository import RunRepository
from agentos.domain.run import AgentRun


@dataclass(frozen=True, slots=True)
class CreateRunCommand:
    """创建 AgentRun 所需的输入参数。

    tenant_id 由认证层提取，禁止由调用方从请求体传入。
    """

    tenant_id: str
    agent_id: str
    metadata: dict[str, Any] = field(default_factory=dict)


class CreateRunUseCase:
    """创建一次新 AgentRun 的用例。

    职责边界：
    - 仅调用 RunRepository Port，不直接访问数据库。
    - 不负责认证，tenant_id 必须由 Interface 层在调用前完成验证。
    - 返回已持久化的领域实体，DTO 转换在 Interface 层完成。
    """

    def __init__(self, repository: RunRepository) -> None:
        self._repo = repository

    async def execute(self, command: CreateRunCommand) -> AgentRun:
        """执行创建流程：构造领域实体并持久化，返回带服务端时间戳的实体。"""
        run = AgentRun.create(
            tenant_id=command.tenant_id,
            agent_id=command.agent_id,
            metadata=command.metadata,
        )
        return await self._repo.create_run(run)
