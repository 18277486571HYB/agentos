"""Sub-Agent 元能力工具定义与结果格式化。

统一包含一期 One-Shot 并行委派（agent.delegate）与二期 Continuable 异步子会话
（agent.spawn / agent.wait / agent.send_message / agent.cancel）。

核心边界：
- 当 spawn_depth < max_spawn_depth 时以固定顺序追加到顶层 tools 定义，保持 Prefix Cache 稳定；
- 当达到深度上限或 max_spawn_depth=0 时物理不注入，防止递归爆炸；
- 子 Agent 的工具与 Skill 只能是父会话的子集，零扩权可能。
"""

from __future__ import annotations

import json
from typing import Any

from agentos.domain.subagent import SubAgentDelegation
from agentos.runtime.model_gateway import ToolDefinition

AGENT_DELEGATE_NAME = "agent.delegate"
AGENT_SPAWN_NAME = "agent.spawn"
AGENT_WAIT_NAME = "agent.wait"
AGENT_SEND_MESSAGE_NAME = "agent.send_message"
AGENT_CANCEL_NAME = "agent.cancel"

SUBAGENT_TOOL_NAMES: frozenset[str] = frozenset(
    {
        AGENT_DELEGATE_NAME,
        AGENT_SPAWN_NAME,
        AGENT_WAIT_NAME,
        AGENT_SEND_MESSAGE_NAME,
        AGENT_CANCEL_NAME,
    }
)

_COMMON_SPAWN_PROPERTIES: dict[str, Any] = {
    "role": {
        "type": "string",
        "description": "子 Agent 角色定位（如 文档检索员、合约审计员、数据汇总专员）",
    },
    "prompt": {
        "type": "string",
        "description": "清晰独立的子任务指令、输入上下文摘要与边界约束",
    },
    "expected_output": {
        "type": "string",
        "description": "可选：期望子 Agent 返回的结果格式或精炼要求",
    },
    "instructions": {
        "type": "string",
        "description": "可选：附加给子 Agent 的系统级行为约束",
    },
    "context_mode": {
        "type": "string",
        "enum": ["fresh", "fork"],
        "default": "fresh",
        "description": (
            "上下文初始化模式：fresh=干净空白窗口（默认，防污染最省 Token）；"
            "fork=克隆当前父会话摘要与近期历史作为起点"
        ),
    },
    "model_tier": {
        "type": "string",
        "enum": ["inherit", "fast", "strong"],
        "default": "inherit",
        "description": "模型档位路由：inherit=继承父模型，fast=高性价比快模型，strong=强推理模型",
    },
    "tool_names": {
        "type": "array",
        "items": {"type": "string"},
        "description": "可选：限定子 Agent 可用的工具子集（必须是当前会话工具的子集，不传则继承）",
    },
    "skill_names": {
        "type": "array",
        "items": {"type": "string"},
        "description": "可选：限定子 Agent 可用的 Skill 子集（不传则继承）",
    },
    "max_steps": {
        "type": "integer",
        "minimum": 1,
        "maximum": 50,
        "description": "可选：限制子 Agent 最大推理步数（不超过父任务上限）",
    },
}


def subagent_tool_definitions() -> list[ToolDefinition]:
    """按固定顺序返回全部 Sub-Agent 元工具定义，保障大模型前缀缓存稳定。"""
    return [
        ToolDefinition(
            name=AGENT_DELEGATE_NAME,
            description=(
                "【同步等待型并行委派】派生一个隔离的子 Agent 执行独立子任务，"
                "同一轮发出多个 agent.delegate 会分布式并行执行并在全部完成后自动返回结果。"
                "适合「派出去干完直接交差」的检索、多文档对比、独立核验场景。"
            ),
            input_schema={
                "type": "object",
                "properties": dict(_COMMON_SPAWN_PROPERTIES),
                "required": ["role", "prompt"],
            },
        ),
        ToolDefinition(
            name=AGENT_SPAWN_NAME,
            description=(
                "【异步可续聊专员】在后台拉起一个持久化的 Sub-Agent 子会话并立即返回 "
                "sub_session_id，不阻塞当前轮次。后续可用 agent.wait 等待完成，"
                "或用 agent.send_message 追问/打回返工。"
            ),
            input_schema={
                "type": "object",
                "properties": dict(_COMMON_SPAWN_PROPERTIES),
                "required": ["role", "prompt"],
            },
        ),
        ToolDefinition(
            name=AGENT_WAIT_NAME,
            description=(
                "等待一个或多个通过 agent.spawn 派生的后台子 Agent 完成"
                "（支持 wait_for=all 或 any），并返回各个子 Agent 的状态与结果摘要。"
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "sub_session_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "可选：要等待的 sub_session_id 列表；留空则等待本会话所有未完成子 Agent"
                        ),
                    },
                    "wait_for": {
                        "type": "string",
                        "enum": ["all", "any"],
                        "default": "all",
                        "description": "all=全部完成才恢复；any=任意一个完成即恢复",
                    },
                },
            },
        ),
        ToolDefinition(
            name=AGENT_SEND_MESSAGE_NAME,
            description=(
                "向通过 agent.spawn 创建且当前空闲的持久化子 Agent 发送追问、"
                "补充要求或打回修改指令；子 Agent 会保留自身完整上下文继续执行。"
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "sub_session_id": {
                        "type": "string",
                        "description": "目标子 Agent 的 sub_session_id",
                    },
                    "message": {
                        "type": "string",
                        "description": "要发送给该子 Agent 的新指令或反馈内容",
                    },
                    "wait": {
                        "type": "boolean",
                        "default": True,
                        "description": (
                            "true=等待该子 Agent 本轮完成并返回结果；false=异步投递立即继续"
                        ),
                    },
                },
                "required": ["sub_session_id", "message"],
            },
        ),
        ToolDefinition(
            name=AGENT_CANCEL_NAME,
            description="立即取消一个仍在后台运行的子 Agent 任务，释放资源并停止计费。",
            input_schema={
                "type": "object",
                "properties": {
                    "sub_session_id": {
                        "type": "string",
                        "description": "要取消的子 Agent sub_session_id",
                    },
                },
                "required": ["sub_session_id"],
            },
        ),
    ]


def serialize_delegation_item(item: SubAgentDelegation) -> dict[str, Any]:
    """将单条委托实体序列化为供模型消费的紧凑结构。"""
    return {
        "delegation_id": str(item.id),
        "sub_session_id": str(item.child_session_id),
        "child_task_id": str(item.child_task_id),
        "role": item.role,
        "mode": item.mode.value,
        "context_mode": item.context_mode.value,
        "model": item.resolved_model,
        "spawn_depth": item.spawn_depth,
        "turn_count": item.turn_count,
        "status": item.status.value,
        "result": item.result_summary,
    }


def format_delegation_result(item: SubAgentDelegation) -> str:
    """格式化单次 agent.delegate / agent.spawn / agent.send_message / agent.cancel 返回。"""
    return json.dumps(serialize_delegation_item(item), ensure_ascii=False)


def format_wait_results(items: list[SubAgentDelegation]) -> str:
    """格式化 agent.wait 批量汇总结果。"""
    return json.dumps(
        {
            "count": len(items),
            "subagents": [serialize_delegation_item(item) for item in items],
        },
        ensure_ascii=False,
    )
