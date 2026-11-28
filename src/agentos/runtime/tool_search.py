"""``tools.search``：在会话已授权的工具范围内做关键词检索。

为什么存在：一次把几百个工具的定义塞进提示词既贵又会让选择精度下降。工具多到
注入预算装不下时，Loop 只注入预算内的工具加这一个检索工具，模型按需要查。

三条边界：
- **检索不能扩权**：候选集恒为「会话范围 ∧ 主体当前授权」，与执行闸门同一判据；
- **只做关键词**：全文检索 + 子串兜底，不做语义/向量检索——检索结果必须可解释、
  可复现，且不引入 embedding 依赖；
- **检索结果显式追加**：命中的工具在下一轮以完整定义注入，模型才能真的调用。
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

from agentos.domain.loop import LoopConfig
from agentos.domain.tool import Tool
from agentos.runtime.model_gateway import ToolDefinition

TOOL_SEARCH_NAME = "tools.search"

TOOL_SEARCH_DESCRIPTION = (
    "在当前会话可用的工具里按关键词检索，返回工具名与用途说明。"
    "本次会话可用工具较多、未全部直接提供时使用：用一句话描述你要做的事"
    "（例如「查询任务失败记录」「创建工单」），命中工具会在下一轮直接可用。"
)

TOOL_SEARCH_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": "关键词，可用空格分隔多个词；匹配工具名、显示名与用途说明",
        },
    },
    "required": ["query"],
}


def search_definition() -> ToolDefinition:
    """注入给模型的检索工具定义。"""
    return ToolDefinition(
        name=TOOL_SEARCH_NAME,
        description=TOOL_SEARCH_DESCRIPTION,
        input_schema=TOOL_SEARCH_SCHEMA,
    )


def format_results(tools: list[Tool]) -> str:
    """把命中工具渲染成给模型看的文本；不返回 schema，完整定义下一轮注入。"""
    if not tools:
        return "没有匹配的工具。可以换一组关键词再试，或直接用现有工具完成。"
    lines = ["匹配到以下工具，下一轮可直接调用："]
    for tool in tools:
        description = " ".join(tool.description.split())
        lines.append(f"- {tool.name}：{description}" if description else f"- {tool.name}")
    return "\n".join(lines)


def definition_bytes(name: str, description: str, input_schema: dict[str, Any]) -> int:
    """估算一个工具定义在提示词里的序列化体积。

    按 UTF-8 字节计，不折算 token：字节数确定、可复现，跨模型不做猜测。
    """
    payload = json.dumps(
        {"name": name, "description": description, "input_schema": input_schema},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return len(payload.encode("utf-8"))


def tool_definition_bytes(tool: Tool) -> int:
    return definition_bytes(tool.name, tool.description, tool.schema.input_schema)


def fit_within_budget(
    tools: Iterable[Tool],
    budget_bytes: int,
) -> tuple[list[Tool], bool]:
    """按顺序装满预算，返回（注入的工具，是否因预算被截断）。

    顺序即 Session 配置顺序，保证同样的配置每次得到同样的注入集合。
    """
    selected: list[Tool] = []
    used = 0
    truncated = False
    for tool in tools:
        cost = tool_definition_bytes(tool)
        if used + cost > budget_bytes:
            truncated = True
            continue
        used += cost
        selected.append(tool)
    return selected, truncated


def search_top_k(loop_config: LoopConfig) -> int:
    return loop_config.tool_search_top_k


def budget_or_default(value: int, default: int) -> int:
    return value if value > 0 else default

