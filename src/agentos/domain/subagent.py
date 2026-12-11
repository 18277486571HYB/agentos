"""Sub-Agent 委派与调用树领域实体；纯标准库实现，不依赖基础设施与框架。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from agentos.domain.errors import InvalidArgumentError

MAX_SUBAGENT_ROLE_CHARS = 128
MAX_SUBAGENT_PROMPT_CHARS = 32_000


class SubAgentMode(StrEnum):
    """子 Agent 委派模式：一期 One-Shot 与二期 Continuable。"""

    DELEGATE = "delegate"
    SPAWN = "spawn"


class SubAgentContextMode(StrEnum):
    """子 Agent 初始上下文模式：fresh（干净空白）或 fork（克隆父会话摘要与近期窗口）。"""

    FRESH = "fresh"
    FORK = "fork"


class SubAgentModelTier(StrEnum):
    """子 Agent 模型路由档位。"""

    INHERIT = "inherit"
    FAST = "fast"
    STRONG = "strong"


class SubAgentWaitMode(StrEnum):
    """父任务等待多个子 Agent 时的聚合模式。"""

    ALL = "all"
    ANY = "any"


class SubAgentStatus(StrEnum):
    """子 Agent 委派记录生命周期状态。"""

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    CLOSED = "closed"

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL_SUBAGENT_STATUSES


_TERMINAL_SUBAGENT_STATUSES: frozenset[SubAgentStatus] = frozenset(
    {
        SubAgentStatus.COMPLETED,
        SubAgentStatus.FAILED,
        SubAgentStatus.CANCELLED,
        SubAgentStatus.CLOSED,
    }
)


@dataclass(frozen=True, slots=True)
class SessionUsageTotals:
    """按 session_id 聚合的 Token、费用与工具调用总量。"""

    session_id: uuid.UUID
    input_tokens: int
    output_tokens: int
    total_tokens: int
    cost_micro_usd: int
    tool_calls: int


@dataclass(frozen=True, slots=True)
class SubAgentDelegation:
    """一次主从 Agent 委派的持久化状态与追踪链路。"""

    id: uuid.UUID
    tenant_id: str
    root_task_id: uuid.UUID
    root_session_id: uuid.UUID
    parent_task_id: uuid.UUID
    parent_session_id: uuid.UUID
    parent_tool_call_id: str
    child_session_id: uuid.UUID
    child_task_id: uuid.UUID
    mode: SubAgentMode
    context_mode: SubAgentContextMode
    role: str
    prompt: str
    model_tier: SubAgentModelTier
    resolved_model: str
    spawn_depth: int
    status: SubAgentStatus
    awaiting_parent: bool
    wait_mode: SubAgentWaitMode
    wait_group_id: str | None
    result_summary: str | None
    turn_count: int
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        tenant_id: str,
        root_task_id: uuid.UUID,
        root_session_id: uuid.UUID,
        parent_task_id: uuid.UUID,
        parent_session_id: uuid.UUID,
        parent_tool_call_id: str,
        child_session_id: uuid.UUID,
        child_task_id: uuid.UUID,
        mode: SubAgentMode | str,
        context_mode: SubAgentContextMode | str,
        role: str,
        prompt: str,
        model_tier: SubAgentModelTier | str,
        resolved_model: str,
        spawn_depth: int,
        awaiting_parent: bool,
        wait_mode: SubAgentWaitMode | str = SubAgentWaitMode.ALL,
        wait_group_id: str | None = None,
        now: datetime | None = None,
    ) -> SubAgentDelegation:
        """构造一条经过边界校验的 RUNNING 状态 Sub-Agent 委派记录。"""
        clean_tenant = tenant_id.strip()
        if not clean_tenant:
            raise InvalidArgumentError("tenant_id 不能为空", field="tenant_id")
        clean_call_id = parent_tool_call_id.strip()
        if not clean_call_id:
            raise InvalidArgumentError("parent_tool_call_id 不能为空", field="parent_tool_call_id")
        clean_role = role.strip() or "子代理"
        if len(clean_role) > MAX_SUBAGENT_ROLE_CHARS:
            raise InvalidArgumentError(
                f"角色名称长度不能超过 {MAX_SUBAGENT_ROLE_CHARS} 字符", field="role"
            )
        clean_prompt = prompt.strip()
        if not clean_prompt:
            raise InvalidArgumentError("子 Agent 任务简报 prompt 不能为空", field="prompt")
        if len(clean_prompt) > MAX_SUBAGENT_PROMPT_CHARS:
            raise InvalidArgumentError(
                f"子 Agent 任务简报长度不能超过 {MAX_SUBAGENT_PROMPT_CHARS} 字符", field="prompt"
            )
        if spawn_depth < 1:
            raise InvalidArgumentError(
                "子 Agent 派生深度 spawn_depth 必须 >= 1", field="spawn_depth"
            )

        resolved_mode = mode if isinstance(mode, SubAgentMode) else SubAgentMode(str(mode))
        resolved_ctx = (
            context_mode
            if isinstance(context_mode, SubAgentContextMode)
            else SubAgentContextMode(str(context_mode))
        )
        resolved_tier = (
            model_tier
            if isinstance(model_tier, SubAgentModelTier)
            else SubAgentModelTier(str(model_tier))
        )
        resolved_wait = (
            wait_mode
            if isinstance(wait_mode, SubAgentWaitMode)
            else SubAgentWaitMode(str(wait_mode))
        )

        timestamp = now or datetime.now(UTC)
        return cls(
            id=uuid.uuid4(),
            tenant_id=clean_tenant,
            root_task_id=root_task_id,
            root_session_id=root_session_id,
            parent_task_id=parent_task_id,
            parent_session_id=parent_session_id,
            parent_tool_call_id=clean_call_id,
            child_session_id=child_session_id,
            child_task_id=child_task_id,
            mode=resolved_mode,
            context_mode=resolved_ctx,
            role=clean_role,
            prompt=clean_prompt,
            model_tier=resolved_tier,
            resolved_model=resolved_model.strip(),
            spawn_depth=spawn_depth,
            status=SubAgentStatus.RUNNING,
            awaiting_parent=awaiting_parent,
            wait_mode=resolved_wait,
            wait_group_id=wait_group_id,
            result_summary=None,
            turn_count=1,
            created_at=timestamp,
            updated_at=timestamp,
            finished_at=None,
        )
