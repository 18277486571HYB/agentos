"""Event Chain 语义策略：决定哪些原始事件进入导航投影。

为什么需要显式策略而不是「凡事件都进链」：Event Chain 描述真实发生过的
执行、交互与状态变化。由已有事件派生出来的摘要（CONTEXT_COMPACTED）、
计费统计（USAGE_RECORDED）、流式分片（MODEL_STREAM_DELTA）与重试注记
（RETRY）不是新事实——进链会让导航出现「虚拟节点」，打断真实叙事，
也会让 history.get_chain 读出并不存在的事件顺序。

未知类型 fail-closed：不在收录集合内一律不进链。新增 EventType 必须
在这里显式决策后才进入链，宁可缺一个导航节点，也不制造脏链。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from agentos.domain.event import EventType

# 进入 Event Chain 的事件类型：真实交互、执行事实与状态变化。
_CHAIN_INCLUDED: frozenset[EventType] = frozenset(
    {
        # 用户交互
        EventType.USER_MESSAGE,
        # Session / Run / Step / Task / Agent 生命周期状态变化
        EventType.SESSION_CREATED,
        EventType.SESSION_RESUMED,
        EventType.SESSION_ARCHIVED,
        EventType.RUN_CREATED,
        EventType.RUN_STARTED,
        EventType.RUN_COMPLETED,
        EventType.RUN_FAILED,
        EventType.RUN_CANCELLED,
        EventType.RUN_RECOVERED,
        EventType.STEP_STARTED,
        EventType.STEP_COMPLETED,
        EventType.STEP_FAILED,
        EventType.TASK_CREATED,
        EventType.TASK_STARTED,
        EventType.TASK_PAUSED,
        EventType.TASK_RESUMED,
        EventType.TASK_COMPLETED,
        EventType.TASK_FAILED,
        EventType.TASK_CANCELLED,
        EventType.AGENT_STARTED,
        EventType.AGENT_STOPPED,
        # 模型与工具执行事实
        EventType.MODEL_REQUEST,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_CALL,
        EventType.TOOL_RESULT,
        EventType.TOOL_ERROR,
        EventType.ERROR,
        # 授权状态变化
        EventType.PERMISSION_REQUESTED,
        EventType.PERMISSION_GRANTED,
        EventType.PERMISSION_DENIED,
        # 人工审批交互（human-in-the-loop 的真实交互事实）
        EventType.APPROVAL_REQUESTED,
        EventType.APPROVAL_DECIDED,
    }
)

# 明确排除的事件类型：派生摘要、统计、流式分片与重试注记。
_CHAIN_EXCLUDED: frozenset[EventType] = frozenset(
    {
        # 派生摘要：覆盖范围由 compressed_to_sequence 表达，不属于原始事件链
        EventType.CONTEXT_COMPACTED,
        # 计费统计不是叙事事实
        EventType.USAGE_RECORDED,
        # 流式分片：最终事实由 MODEL_RESPONSE 承载
        EventType.MODEL_STREAM_DELTA,
        # 重试注记：失败本身由 TOOL_ERROR / ERROR 承载
        EventType.RETRY,
    }
)


class EventChainPolicy:
    """Event Chain 收录策略（纯函数，便于单测与审计）。"""

    @staticmethod
    def in_chain(event_type: EventType) -> bool:
        """该事件类型是否属于原始事件链；未知类型一律不进链（fail-closed）。"""
        if event_type in _CHAIN_EXCLUDED:
            return False
        return event_type in _CHAIN_INCLUDED


@dataclass(frozen=True, slots=True)
class EventNavigationNode:
    """Event Chain 的导航投影节点：只记录前后指针，不复制事件内容。

    独立于 agent_events（append-only，不可回写 next 指针），由 EventStore
    在同一事务内维护；sequence 为原始事件的 sequence，但相邻节点的
    sequence 不要求连续（中间被排除的派生事件不占节点）。
    """

    tenant_id: str
    session_id: uuid.UUID
    event_id: uuid.UUID
    sequence: int
    prev_event_id: uuid.UUID | None
    next_event_id: uuid.UUID | None
