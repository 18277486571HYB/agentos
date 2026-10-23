"""上下文摘要的格式契约与校验。

摘要由压缩模型生成，是模型在后续轮次唯一能看到的那段历史的替代品。
格式不合格、超长或空白的摘要等同于语义丢失，必须在写入事实源之前拒绝，
而不是修补后继续使用。
"""

from __future__ import annotations

# 摘要必须覆盖的分节。用固定标题而不是自由散文：既让模型知道该留住什么，
# 也让应用层可以用确定性的规则判断「关键事实是否写进摘要」。
SECTION_MARKERS: tuple[str, ...] = (
    "目标",
    "关键事实",
    "工具与结果",
    "错误与未解决",
    "下一步",
)

# 模型偶尔会把对话重新拼回带角色前缀的形式；这类输出不是摘要，
# 直接回灌给下一次调用会污染上下文。
_ROLE_PREFIXES: tuple[str, ...] = (
    "system:",
    "assistant:",
    "user:",
    "tool:",
    "系统：",
    "助手：",
    "用户：",
    "工具：",
)

FORMAT_GUIDE = (
    "输出必须是纯文本，并且严格包含以下五个 Markdown 二级标题分节，"
    "每个分节都要有实际内容，不得留空：\n"
    "## 目标\n"
    "## 关键事实\n"
    "## 工具与结果\n"
    "## 错误与未解决\n"
    "## 下一步\n"
    "不要输出角色前缀（system:/user:/assistant:/tool:），不要输出代码围栏，"
    "不要输出 JSON，不要输出任何解释性开场白。"
)


class ContextSummaryFormatError(ValueError):
    """摘要不符合契约：为空、超长、缺分节或混入角色前缀。"""


def validate_summary(text: str, *, max_chars: int) -> str:
    """校验摘要并返回去除首尾空白后的文本；不合格时抛出格式错误。"""
    summary = text.strip()
    if not summary:
        raise ContextSummaryFormatError("摘要为空")
    if len(summary) > max_chars:
        raise ContextSummaryFormatError(
            f"摘要超长：{len(summary)} 字符，上限 {max_chars} 字符"
        )
    if "```" in summary:
        raise ContextSummaryFormatError("摘要包含代码围栏")
    for line in summary.splitlines():
        normalized = line.strip().lower()
        if any(normalized.startswith(prefix) for prefix in _ROLE_PREFIXES):
            raise ContextSummaryFormatError("摘要包含角色前缀")
    sections = _sections(summary)
    missing = [marker for marker in SECTION_MARKERS if marker not in sections]
    if missing:
        raise ContextSummaryFormatError(f"摘要缺少分节：{'、'.join(missing)}")
    empty = [marker for marker in SECTION_MARKERS if not sections[marker].strip()]
    if empty:
        raise ContextSummaryFormatError(f"摘要分节为空：{'、'.join(empty)}")
    return summary


def _sections(summary: str) -> dict[str, str]:
    """按标题切分摘要正文；未知标题的内容归入上一个已知分节。"""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for line in summary.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            title = stripped.lstrip("#").strip()
            marker = next((m for m in SECTION_MARKERS if m in title), None)
            current = marker
            if marker is not None:
                sections.setdefault(marker, [])
            continue
        if current is not None:
            sections[current].append(stripped)
    return {marker: "\n".join(lines).strip() for marker, lines in sections.items()}
