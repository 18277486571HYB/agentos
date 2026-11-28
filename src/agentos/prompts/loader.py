"""从打包资源读取 AgentOS 平台基础提示词。"""

from __future__ import annotations

from importlib.resources import files

BASE_AGENT_PROMPT_VERSION = "1"
_RESOURCE_NAME = "base_agent.txt"


def load_base_agent_prompt() -> str:
    """读取并规范化平台基础提示词，资源缺失或为空时明确失败。"""
    prompt = files("agentos.prompts").joinpath(_RESOURCE_NAME).read_text(encoding="utf-8").strip()
    if not prompt:
        raise RuntimeError(f"AgentOS 基础提示词资源为空：{_RESOURCE_NAME}")
    return prompt
