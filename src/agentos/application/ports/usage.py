"""Usage-aware adapter ports used by optional provider metering paths."""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.loop import UsageMetrics


@runtime_checkable
class UsageRecorder(Protocol):
    """持久化一次供应商用量；实现方负责事务和账本映射。"""

    async def record_metrics(
        self,
        *,
        usage: UsageMetrics,
        tenant_id: str,
        agent_id: str,
        session_id: uuid.UUID | None = None,
        task_id: uuid.UUID | None = None,
        run_id: uuid.UUID | None = None,
        model_id: str | None = None,
        correlation_id: str | None = None,
        metadata: dict[str, object] | None = None,
    ) -> None:
        """将标准化 usage 映射到 AgentOS UsageRecord。"""
        ...
