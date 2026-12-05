"""``skills.search``：在 Session 配置的 Skill 范围内做关键词检索。

为什么存在：Skill 正文动辄数千 token，全量注入系统提示词会让上下文被
专业知识淹没。启动时只提供轻量索引（name + description），模型需要时
再经 ``skills.load`` 读取正文——与 ``tools.search`` 的渐进式加载同一思路。

三条边界：
- **候选集恒为 Session 配置**：``session_skill_names`` 是唯一范围来源，
  模型传什么关键词都扩不了权；范围在 Loop 侧解析后传入，这里不做授权判定。
- **只做关键词**：名称/描述/显示名的子串与分词匹配，可解释、可复现，
  不引入 embedding 依赖。
- **命中即提示加载**：返回的 name 供模型下一步调 ``skills.load``。
"""

from __future__ import annotations

from typing import Any

from agentos.domain.skill import Skill
from agentos.runtime.model_gateway import ToolDefinition

SKILL_SEARCH_NAME = "skills.search"

SKILL_SEARCH_DESCRIPTION = (
    "在当前会话可用的专业能力（Skill）里按关键词检索，返回名称与用途说明。"
    "需要某个领域的专业知识或工作流程时使用（例如「SQL 优化」「代码审查」），"
    "命中后用 skills.load 读取完整内容。"
)

SKILL_SEARCH_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": "关键词，可用空格分隔多个词；匹配 Skill 名称、显示名与用途说明",
        },
    },
    "required": ["query"],
}


def skill_search_definition() -> ToolDefinition:
    """注入给模型的 Skill 检索工具定义。"""
    return ToolDefinition(
        name=SKILL_SEARCH_NAME,
        description=SKILL_SEARCH_DESCRIPTION,
        input_schema=SKILL_SEARCH_SCHEMA,
    )


def search_skills(skills: list[Skill], query: str, limit: int) -> list[Skill]:
    """在候选 Skill 上做关键词检索；纯函数，便于单测。

    匹配规则：query 按空白分词，每个词命中 name / display_name / description
    的不区分大小写子串即算命中；全部词命中排前，部分命中按词数降序。
    """
    terms = [t for t in query.lower().split() if t]
    if not terms:
        return []
    scored: list[tuple[int, int, Skill]] = []
    for skill in skills:
        haystacks = (
            skill.name.lower(),
            skill.display_name.lower(),
            skill.description.lower(),
        )
        hits = sum(1 for term in terms if any(term in h for h in haystacks))
        if hits:
            scored.append((hits, len(skills) - skills.index(skill), skill))
    scored.sort(key=lambda item: (-item[0], item[1]))
    return [skill for _, _, skill in scored[:limit]]


def format_skill_results(skills: list[Skill]) -> str:
    """把命中 Skill 渲染成给模型看的文本；不返回正文，正文经 skills.load 读取。"""
    if not skills:
        return "没有匹配的 Skill。可以换一组关键词再试，或直接基于自身能力完成任务。"
    lines = ["匹配到以下 Skill，用 skills.load 加载完整内容："]
    for skill in skills:
        description = " ".join(skill.description.split())
        lines.append(
            f"- {skill.name}（v{skill.version}）：{description}"
            if description
            else f"- {skill.name}（v{skill.version}）"
        )
    return "\n".join(lines)
