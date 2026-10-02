"""RunRepository Port：应用层对运行记录持久化的抽象接口。

规则：此文件只能引用 domain 层和 stdlib，禁止出现任何 ORM / SQL / asyncpg 导入。
"""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.run import AgentRun, AgentStep, RunStatus


@runtime_checkable
class RunRepository(Protocol):
    """持久化 AgentRun 与 AgentStep 的端口接口。

    所有方法均为 async，调用方必须在 asyncio 事件循环中使用。
    所有写操作必须先完成租户归属校验，再执行持久化。
    """

    async def create_run(self, run: AgentRun) -> AgentRun:
        """持久化一条新 AgentRun，返回带有服务端时间戳的实体。"""
        ...

    async def get_run(self, *, tenant_id: str, run_id: uuid.UUID) -> AgentRun | None:
        """按租户和 ID 查询 AgentRun；不存在时返回 None。"""
        ...

    async def update_run_status(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
        status: RunStatus,
    ) -> AgentRun:
        """更新运行状态；运行不属于该租户时抛出 RunNotFoundError。"""
        ...

    async def create_step(self, step: AgentStep) -> AgentStep:
        """持久化一条新 AgentStep，返回带有服务端时间戳的实体。"""
        ...

    async def list_steps(
        self,
        *,
        tenant_id: str,
        run_id: uuid.UUID,
    ) -> list[AgentStep]:
        """返回某次运行的所有步骤，按 step_index 升序排列。"""
        ...


class RunNotFoundError(Exception):
    """当按 tenant_id + run_id 未找到 AgentRun 时抛出。"""

    def __init__(self, tenant_id: str, run_id: uuid.UUID) -> None:
        super().__init__(f"AgentRun not found: tenant={tenant_id} run={run_id}")
        self.tenant_id = tenant_id
        self.run_id = run_id
