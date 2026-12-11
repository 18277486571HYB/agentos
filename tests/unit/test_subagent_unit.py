"""Sub-Agent 单元测试（护栏配置、元工具定义、fork 历史清洗、模型路由与权限交集）。"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime

import pytest

from agentos.application.settings_registry import SettingsDefaults
from agentos.application.subagent_service import (
    _build_fork_events_for_child,
    _intersect_preserving_order,
)
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig
from agentos.domain.runtime_policy import RuntimePolicyError, parse_runtime_policy
from agentos.domain.subagent import (
    SubAgentContextMode,
    SubAgentDelegation,
    SubAgentMode,
    SubAgentModelTier,
    SubAgentStatus,
    SubAgentWaitMode,
)
from agentos.runtime.subagent_tools import (
    AGENT_CANCEL_NAME,
    AGENT_DELEGATE_NAME,
    AGENT_SEND_MESSAGE_NAME,
    AGENT_SPAWN_NAME,
    AGENT_WAIT_NAME,
    format_delegation_result,
    format_wait_results,
    subagent_tool_definitions,
)

_TENANT = "tenant-subagent-unit"


def test_subagent_guardrail_policy_defaults_and_validation() -> None:
    """校验 Sub-Agent 护栏参数默认值、越界拒绝与策略往返解析。"""
    default_cfg = LoopConfig()
    assert default_cfg.max_spawn_depth == 2
    assert default_cfg.max_subagents_per_task == 8
    assert default_cfg.subagent_fast_model == ""
    assert default_cfg.subagent_strong_model == ""

    policy_dict = SettingsDefaults.default_runtime_policy_dict()
    assert policy_dict["max_spawn_depth"] == 2
    assert policy_dict["max_subagents_per_task"] == 8
    assert policy_dict["subagent_fast_model"] == ""
    assert policy_dict["subagent_strong_model"] == ""

    parsed = parse_runtime_policy(
        {
            "max_spawn_depth": 3,
            "max_subagents_per_task": 12,
            "subagent_fast_model": " gpt-4o-mini ",
            "subagent_strong_model": "claude-opus-4-1",
        }
    )
    assert parsed.max_spawn_depth == 3
    assert parsed.max_subagents_per_task == 12
    assert parsed.subagent_fast_model == "gpt-4o-mini"
    assert parsed.subagent_strong_model == "claude-opus-4-1"

    with pytest.raises(RuntimePolicyError, match="max_spawn_depth"):
        parse_runtime_policy({"max_spawn_depth": 6})

    with pytest.raises(RuntimePolicyError, match="max_subagents_per_task"):
        parse_runtime_policy({"max_subagents_per_task": 0})

    with pytest.raises(RuntimePolicyError, match="subagent_fast_model"):
        parse_runtime_policy({"subagent_fast_model": "x" * 129})


def test_subagent_tool_definitions_fixed_order_and_formatters() -> None:
    """校验 Sub-Agent 5 个元工具顺序固定及结果序列化结构。"""
    defs = subagent_tool_definitions()
    assert [d.name for d in defs] == [
        AGENT_DELEGATE_NAME,
        AGENT_SPAWN_NAME,
        AGENT_WAIT_NAME,
        AGENT_SEND_MESSAGE_NAME,
        AGENT_CANCEL_NAME,
    ]
    delegate_schema = defs[0].input_schema
    assert delegate_schema["required"] == ["role", "prompt"]
    assert delegate_schema["properties"]["context_mode"]["enum"] == ["fresh", "fork"]
    assert delegate_schema["properties"]["model_tier"]["enum"] == ["inherit", "fast", "strong"]

    now = datetime.now(UTC)
    delegation = SubAgentDelegation(
        id=uuid.uuid4(),
        tenant_id=_TENANT,
        root_task_id=uuid.uuid4(),
        root_session_id=uuid.uuid4(),
        parent_task_id=uuid.uuid4(),
        parent_session_id=uuid.uuid4(),
        parent_tool_call_id="call-1",
        child_session_id=uuid.uuid4(),
        child_task_id=uuid.uuid4(),
        mode=SubAgentMode.SPAWN,
        context_mode=SubAgentContextMode.FORK,
        role="文档审计员",
        prompt="检查合同条款",
        model_tier=SubAgentModelTier.STRONG,
        resolved_model="claude-opus-4-1",
        spawn_depth=1,
        status=SubAgentStatus.COMPLETED,
        awaiting_parent=False,
        wait_mode=SubAgentWaitMode.ALL,
        wait_group_id="call-1",
        result_summary="全部合规",
        turn_count=2,
        created_at=now,
        updated_at=now,
        finished_at=now,
    )

    single_payload = json.loads(format_delegation_result(delegation))
    assert single_payload["sub_session_id"] == str(delegation.child_session_id)
    assert single_payload["status"] == "completed"
    assert single_payload["turn_count"] == 2
    assert single_payload["result"] == "全部合规"

    wait_payload = json.loads(format_wait_results([delegation]))
    assert wait_payload["count"] == 1
    assert wait_payload["subagents"][0]["role"] == "文档审计员"


def test_build_fork_events_for_child_cleans_pending_and_failed_steps() -> None:
    """fork 克隆应保留已闭合对话，并剥离失败任务与末尾未闭合的 tool_calls。"""
    parent_sid = uuid.uuid4()
    child_sid = uuid.uuid4()
    ok_task = uuid.uuid4()
    failed_task = uuid.uuid4()
    inflight_task = uuid.uuid4()

    events = [
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.USER_MESSAGE,
            task_id=ok_task,
            payload={"content": "先查一下订单 1001"},
        ).with_sequence(1),
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.MODEL_RESPONSE,
            task_id=ok_task,
            payload={
                "content": "",
                "tool_calls": [{"id": "call-ok", "name": "orders.get", "arguments_json": "{}"}],
            },
        ).with_sequence(2),
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.TOOL_RESULT,
            task_id=ok_task,
            correlation_id="call-ok",
            payload={"tool_call_id": "call-ok", "tool_name": "orders.get", "output": "paid"},
        ).with_sequence(3),
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.MODEL_RESPONSE,
            task_id=ok_task,
            payload={"content": "订单 1001 已支付"},
        ).with_sequence(4),
        # 失败任务应整体跳过
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.USER_MESSAGE,
            task_id=failed_task,
            payload={"content": "失败的任务消息"},
        ).with_sequence(5),
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.TASK_FAILED,
            task_id=failed_task,
            payload={"error": "boom"},
        ).with_sequence(6),
        # 瞬时上下文注入不克隆
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.USER_MESSAGE,
            task_id=inflight_task,
            payload={"content": "临时技能说明", "context_policy": "ephemeral"},
        ).with_sequence(7),
        # 当前正在执行的任务：先有一条用户提问，再发出尚未返回结果的 delegate/spawn 调用
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.USER_MESSAGE,
            task_id=inflight_task,
            payload={"content": "继续分析对账单"},
        ).with_sequence(8),
        AgentEvent.create(
            tenant_id=_TENANT,
            session_id=parent_sid,
            event_type=EventType.MODEL_RESPONSE,
            task_id=inflight_task,
            payload={
                "content": "",
                "tool_calls": [
                    {"id": "call-pending-spawn", "name": "agent.spawn", "arguments_json": "{}"}
                ],
            },
        ).with_sequence(9),
    ]

    cloned = _build_fork_events_for_child(events, tenant_id=_TENANT, child_session_id=child_sid)
    assert len(cloned) == 5
    assert [e.event_type for e in cloned] == [
        EventType.USER_MESSAGE,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_RESULT,
        EventType.MODEL_RESPONSE,
        EventType.USER_MESSAGE,
    ]
    assert all(e.session_id == child_sid for e in cloned)
    assert all(e.task_id is None for e in cloned)
    assert cloned[-1].payload["content"] == "继续分析对账单"


def test_intersect_preserving_order_prevents_privilege_escalation() -> None:
    """子 Agent 工具与 Skill 权限交集不得包含父会话之外的越权项，且保留请求顺序。"""
    parent_tools = ["tools.search", "memory.search", "orders.read", "orders.write"]
    # 请求中包含越权工具 admin.delete 及重复项
    subset = _intersect_preserving_order(
        parent_tools,
        ["orders.read", "admin.delete", "memory.search", "orders.read"],
    )
    assert subset == ["orders.read", "memory.search"]

    # 未显式限定时完整继承（去重）
    inherited = _intersect_preserving_order(["a", "b", "a"], None)
    assert inherited == ["a", "b"]
