"""Runtime 确定性生命周期 Hooks 评估器（纯标准库 + Domain hooks 类型）。

职责：
- ``evaluate_before_tool``：在工具实际执行前按 ``ToolGuardHook`` 规则校验必传参数、数值边界、
  枚举白名单与禁止正则；不通过则直接拦截，避免产生任何外部副作用。
- ``apply_after_tool``：在工具结果入库并喂给大模型前执行确定性 PII/密钥正则脱敏与字符裁剪。
- ``evaluate_before_finish``：在大模型准备结束回答前做确定性验收门禁（必调工具核验、
  结构化 JSON Schema 校验、禁止内容模式拦截）。
"""

from __future__ import annotations

import fnmatch
import json
import re
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any

from agentos.domain.hooks import FinishGateHook, SessionHooksConfig

# 与沙箱 Redactor 同口径，但保持 Runtime 层纯 stdlib 零基础设施反向依赖。
_AFTER_TOOL_PII_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
        ),
        "[已脱敏:PRIVATE_KEY]",
    ),
    (
        re.compile(r"\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16})\b"),
        "[已脱敏:SECRET]",
    ),
    (
        re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-]{12,}\b"),
        "Bearer [已脱敏:SECRET]",
    ),
    (
        re.compile(
            r"(?<!\d)(?:[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx])(?!\d)"
        ),
        "[已脱敏:ID_CARD]",
    ),
    (
        re.compile(r"(?<!\d)(?:62\d{14,17}|4\d{15}|5[1-5]\d{14})(?!\d)"),
        "[已脱敏:BANK_CARD]",
    ),
    (
        re.compile(r"(?<!\d)(?:\+?86[- ]?)?(1[3-9]\d{9})(?!\d)"),
        "[已脱敏:PHONE]",
    ),
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "[已脱敏:EMAIL]",
    ),
)

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)\s*```", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class HookDecision:
    """Hook 确定性裁决结果。"""

    allowed: bool
    reason: str = ""


def _matches_tool(pattern: str, tool_name: str) -> bool:
    return fnmatch.fnmatchcase(tool_name, pattern)


def _to_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value.strip():
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def evaluate_before_tool(
    hooks: SessionHooksConfig,
    *,
    tool_name: str,
    args: Mapping[str, Any],
) -> HookDecision:
    """在工具执行前逐条校验匹配的 ``before_tool`` 守卫规则。"""
    if not hooks.before_tool:
        return HookDecision(allowed=True)

    serialized_args: str | None = None
    for rule in hooks.before_tool:
        if not _matches_tool(rule.tool_pattern, tool_name):
            continue

        suffix = f"（{rule.message}）" if rule.message else ""

        for req_field in rule.required_args:
            val = args.get(req_field)
            if val is None or (isinstance(val, str) and not val.strip()):
                return HookDecision(
                    allowed=False,
                    reason=(
                        f"before_tool 规则拦截 {tool_name}：缺少必填参数 {req_field!r}{suffix}"
                    ),
                )

        for bound in rule.numeric_bounds:
            if bound.field not in args or args.get(bound.field) is None:
                continue
            num = _to_number(args.get(bound.field))
            if num is None:
                return HookDecision(
                    allowed=False,
                    reason=(
                        f"before_tool 规则拦截 {tool_name}："
                        f"参数 {bound.field!r} 必须是数值类型{suffix}"
                    ),
                )
            if bound.min_value is not None and num < bound.min_value:
                return HookDecision(
                    allowed=False,
                    reason=(
                        f"before_tool 规则拦截 {tool_name}："
                        f"参数 {bound.field!r}={num} 小于允许下限 {bound.min_value}{suffix}"
                    ),
                )
            if bound.max_value is not None and num > bound.max_value:
                return HookDecision(
                    allowed=False,
                    reason=(
                        f"before_tool 规则拦截 {tool_name}："
                        f"参数 {bound.field!r}={num} 超过允许上限 {bound.max_value}{suffix}"
                    ),
                )

        for field_name, allowed in rule.allowed_values:
            if field_name not in args or args.get(field_name) is None:
                continue
            actual = str(args.get(field_name))
            if actual not in allowed:
                return HookDecision(
                    allowed=False,
                    reason=(
                        f"before_tool 规则拦截 {tool_name}："
                        f"参数 {field_name!r}={actual!r} 不在允许枚举 {list(allowed)} 内{suffix}"
                    ),
                )

        if rule.forbidden_patterns:
            if serialized_args is None:
                serialized_args = json.dumps(dict(args), ensure_ascii=False, sort_keys=True)
            for pat in rule.forbidden_patterns:
                if re.search(pat, serialized_args):
                    return HookDecision(
                        allowed=False,
                        reason=(
                            f"before_tool 规则拦截 {tool_name}：参数命中禁止模式 {pat!r}{suffix}"
                        ),
                    )

    return HookDecision(allowed=True)


def apply_after_tool(
    hooks: SessionHooksConfig,
    *,
    tool_name: str,
    output: str,
) -> tuple[str, bool]:
    """按匹配的 ``after_tool`` 规则脱敏并裁剪工具输出，返回 ``(输出文本, 是否发生改写)``。"""
    if not hooks.after_tool or not output:
        return output, False

    current = output
    changed = False
    for rule in hooks.after_tool:
        if not _matches_tool(rule.tool_pattern, tool_name):
            continue
        if rule.redact_pii:
            for pattern, replacement in _AFTER_TOOL_PII_PATTERNS:
                updated, subs = pattern.subn(replacement, current)
                if subs > 0:
                    current = updated
                    changed = True
        if rule.max_output_chars is not None and len(current) > rule.max_output_chars:
            current = (
                current[: rule.max_output_chars]
                + f"\n...[after_tool 规则裁剪至 {rule.max_output_chars} 字符]"
            )
            changed = True
    return current, changed


def _extract_json_object(text: str) -> dict[str, Any] | None:
    """从最终回复或 ```json 代码块中解析 JSON 对象。"""
    stripped = text.strip()
    candidates: list[str] = [stripped] if stripped else []
    for match in _JSON_FENCE_RE.finditer(text):
        fenced = match.group(1).strip()
        if fenced:
            candidates.append(fenced)
    for raw in candidates:
        try:
            parsed = json.loads(raw)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def evaluate_before_finish(
    gate: FinishGateHook,
    *,
    final_output: str,
    succeeded_tools: Collection[str],
) -> HookDecision:
    """在模型提交最终回答前执行确定性验收门禁。"""
    if gate.required_tools:
        missing_tools = [
            req
            for req in gate.required_tools
            if not any(_matches_tool(req, actual) for actual in succeeded_tools)
        ]
        if missing_tools:
            return HookDecision(
                allowed=False,
                reason=f"尚未成功执行必需前置工具：{', '.join(missing_tools)}",
            )

    if gate.require_json or gate.required_json_fields:
        parsed = _extract_json_object(final_output)
        if parsed is None:
            return HookDecision(
                allowed=False,
                reason="最终回复必须是合法的 JSON 对象（可直接输出或使用 ```json 代码块包裹）",
            )
        missing_fields = [
            field
            for field in gate.required_json_fields
            if field not in parsed
            or parsed[field] is None
            or (isinstance(parsed[field], str) and not parsed[field].strip())
        ]
        if missing_fields:
            return HookDecision(
                allowed=False,
                reason=f"JSON 输出缺少必填非空字段：{', '.join(missing_fields)}",
            )

    for pat in gate.forbidden_patterns:
        if re.search(pat, final_output):
            return HookDecision(
                allowed=False,
                reason=f"最终回复命中禁止内容模式 {pat!r}",
            )

    return HookDecision(allowed=True)
