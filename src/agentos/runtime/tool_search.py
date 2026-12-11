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
from collections.abc import Iterable, Sequence
from typing import Any

from agentos.domain.loop import LoopConfig, ToolCall
from agentos.domain.model_history import estimate_tokens
from agentos.domain.tool import Tool
from agentos.runtime.model_gateway import ToolDefinition

TOOL_SEARCH_NAME = "tools.search"
TOOL_INVOKE_NAME = "tools.invoke"

TOOL_SEARCH_DESCRIPTION = (
    "在当前会话可用的工具里按关键词检索，返回工具名、用途说明与参数定义。"
    "本次会话可用工具较多、未全部直接提供时使用：用一句话描述你要做的事"
    "（例如「查询任务失败记录」「创建工单」），命中后请通过 tools.invoke 调用目标工具。"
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

TOOL_INVOKE_DESCRIPTION = (
    "按名称调用通过 tools.search 发现的扩展工具。"
    "为保持提示词前缀缓存稳定，扩展工具不会动态修改顶层工具列表，统一经本代理工具执行；"
    "目标工具同样受会话范围、权限与审批策略约束。"
)

TOOL_INVOKE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "要调用的目标工具完整名称（如 tools.search 返回的工具名）",
        },
        "arguments": {
            "type": "object",
            "description": "传给目标工具的参数对象，需符合目标工具的参数 schema",
            "default": {},
        },
    },
    "required": ["name"],
}


def search_definition() -> ToolDefinition:
    """注入给模型的检索工具定义。"""
    return ToolDefinition(
        name=TOOL_SEARCH_NAME,
        description=TOOL_SEARCH_DESCRIPTION,
        input_schema=TOOL_SEARCH_SCHEMA,
    )


def invoke_definition() -> ToolDefinition:
    """注入给模型的稳定前缀代理调用工具定义。"""
    return ToolDefinition(
        name=TOOL_INVOKE_NAME,
        description=TOOL_INVOKE_DESCRIPTION,
        input_schema=TOOL_INVOKE_SCHEMA,
    )


def format_results(tools: list[Tool], *, include_schema: bool = False) -> str:
    """把命中工具渲染成给模型看的文本。

    ``include_schema=True`` 时同时附带确定性排序的精简参数 Schema，并指引模型通过
    ``tools.invoke`` 调用——将扩展工具信息追加在对话末尾而非改写顶层 ``tools``
    数组，避免击穿大模型的 Prefix Cache。
    """
    if not tools:
        return "没有匹配的工具。可以换一组关键词再试，或直接用现有工具完成。"
    if include_schema:
        lines = [f"匹配到以下工具，请直接使用 {TOOL_INVOKE_NAME}(name=..., arguments=...) 调用："]
        for tool in tools:
            description = " ".join(tool.description.split())
            schema_json = json.dumps(
                tool.schema.input_schema,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            header = f"- {tool.name}：{description}" if description else f"- {tool.name}"
            lines.append(f"{header}\n  参数 schema：{schema_json}")
        return "\n".join(lines)
    lines = ["匹配到以下工具，下一轮可直接调用："]
    for tool in tools:
        description = " ".join(tool.description.split())
        lines.append(f"- {tool.name}：{description}" if description else f"- {tool.name}")
    return "\n".join(lines)


def unwrap_tool_invoke(
    tool_call: ToolCall,
    *,
    forbidden_targets: Iterable[str] = (),
) -> ToolCall:
    """将 ``tools.invoke`` 代理调用解包为目标业务工具的真实 ToolCall。

    保留原始 ``tool_call.id`` 以维持 assistant/tool 协议配对与确定性 Operation ID；
    禁止递归代理元工具，避免绕过元能力隔离边界。
    """
    raw_name = tool_call.args.get("name")
    if not isinstance(raw_name, str) or not raw_name.strip():
        raise ValueError(f"{TOOL_INVOKE_NAME} 缺少有效的目标工具名 name")
    target_name = raw_name.strip()
    blocked = {TOOL_SEARCH_NAME, TOOL_INVOKE_NAME, *forbidden_targets}
    if target_name in blocked:
        raise ValueError(
            f"工具 {target_name!r} 属于内置元工具，请直接调用而非通过 {TOOL_INVOKE_NAME}"
        )

    raw_args = tool_call.args.get("arguments", {})
    if raw_args is None:
        target_args: dict[str, Any] = {}
    elif isinstance(raw_args, dict):
        target_args = dict(raw_args)
    else:
        raise ValueError(f"{TOOL_INVOKE_NAME} 的 arguments 参数必须是 JSON 对象")

    return ToolCall(
        id=tool_call.id,
        tool_name=target_name,
        args=target_args,
        call_type=tool_call.call_type,
        arguments_json=json.dumps(target_args, ensure_ascii=False, sort_keys=True),
    )


def estimate_tools_tokens(tools: Sequence[Any]) -> int:
    """保守估算本轮注入模型的全部工具定义所占用的 Token 数。

    与 ``definition_bytes`` 保持同一序列化口径，按 ``sort_keys=True`` 保证估算确定性，
    供上下文预算总账计入 ``reserved_tokens``，防止工具定义叠加长历史后撞穿模型窗口。
    """
    if not tools:
        return 0
    total = 0
    for tool in tools:
        if isinstance(tool, dict):
            payload_obj: Any = tool
        else:
            payload_obj = {
                "name": getattr(tool, "name", ""),
                "description": getattr(tool, "description", ""),
                "input_schema": getattr(tool, "input_schema", {}),
            }
        serialized = json.dumps(
            payload_obj,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        total += estimate_tokens(serialized)
    return total


def definition_bytes(name: str, description: str, input_schema: dict[str, Any]) -> int:
    """估算一个工具定义在提示词里的序列化体积。

    按 UTF-8 字节计，不折算 token：字节数确定、可复现，跨模型不做猜测。
    """
    payload = json.dumps(
        {"name": name, "description": description, "input_schema": input_schema},
        ensure_ascii=False,
        sort_keys=True,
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
