"""会话级确定性生命周期 Hooks（before_tool / after_tool / before_finish）领域模型。

规则：
- 只依赖标准库，绝不引入框架、数据库或基础设施 SDK；
- 配置在写入 Session 与进入 AgentLoop 前经过强白名单与正则合法性校验，
  确保「软语义推理归模型，硬边界验收与规则拦截归程序」。
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

MAX_HOOK_RULES_PER_STAGE = 32
MAX_FINISH_GATE_RETRIES = 5
MAX_AFTER_TOOL_CHARS = 100_000
MIN_AFTER_TOOL_CHARS = 256


class HookConfigError(ValueError):
    """Session Hook 配置格式或取值不合法。"""


@dataclass(frozen=True, slots=True)
class NumericBound:
    """工具数值参数上下限约束。"""

    field: str
    min_value: float | None = None
    max_value: float | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"field": self.field}
        if self.min_value is not None:
            out["min"] = self.min_value
        if self.max_value is not None:
            out["max"] = self.max_value
        return out


@dataclass(frozen=True, slots=True)
class ToolGuardHook:
    """``before_tool`` 规则：在业务工具执行前做确定性参数校验与危险内容拦截。"""

    tool_pattern: str
    required_args: tuple[str, ...] = ()
    numeric_bounds: tuple[NumericBound, ...] = ()
    allowed_values: tuple[tuple[str, tuple[str, ...]], ...] = ()
    forbidden_patterns: tuple[str, ...] = ()
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "tool_pattern": self.tool_pattern,
            "required_args": list(self.required_args),
            "numeric_bounds": [b.to_dict() for b in self.numeric_bounds],
            "allowed_values": {k: list(v) for k, v in self.allowed_values},
            "forbidden_patterns": list(self.forbidden_patterns),
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class AfterToolHook:
    """``after_tool`` 规则：在工具返回写入事件流前做确定性 PII 脱敏与长度控制。"""

    tool_pattern: str
    redact_pii: bool = False
    max_output_chars: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "tool_pattern": self.tool_pattern,
            "redact_pii": self.redact_pii,
        }
        if self.max_output_chars is not None:
            out["max_output_chars"] = self.max_output_chars
        return out


@dataclass(frozen=True, slots=True)
class FinishGateHook:
    """``before_finish`` 验收门禁：模型给出最终答复前必须通过的硬性检查。"""

    required_tools: tuple[str, ...] = ()
    require_json: bool = False
    required_json_fields: tuple[str, ...] = ()
    forbidden_patterns: tuple[str, ...] = ()
    max_retries: int = 2
    on_exhausted: Literal["fail", "allow"] = "fail"

    def to_dict(self) -> dict[str, Any]:
        return {
            "required_tools": list(self.required_tools),
            "require_json": self.require_json,
            "required_json_fields": list(self.required_json_fields),
            "forbidden_patterns": list(self.forbidden_patterns),
            "max_retries": self.max_retries,
            "on_exhausted": self.on_exhausted,
        }


@dataclass(frozen=True, slots=True)
class SessionHooksConfig:
    """单会话完整的生命周期 Hook 配置。"""

    before_tool: tuple[ToolGuardHook, ...] = ()
    after_tool: tuple[AfterToolHook, ...] = ()
    before_finish: FinishGateHook | None = None

    @property
    def is_empty(self) -> bool:
        return not self.before_tool and not self.after_tool and self.before_finish is None

    def for_subagent(self) -> SessionHooksConfig:
        """构造子 Agent 继承的 Hooks：保留工具级安检与脱敏，剥离主任务交卷验收门禁。"""
        return SessionHooksConfig(
            before_tool=self.before_tool,
            after_tool=self.after_tool,
            before_finish=None,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "before_tool": [h.to_dict() for h in self.before_tool],
            "after_tool": [h.to_dict() for h in self.after_tool],
            "before_finish": self.before_finish.to_dict() if self.before_finish else None,
        }


def _str_tuple(raw: Any, *, field_name: str, max_items: int = 32) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise HookConfigError(f"{field_name} 必须是字符串列表")
    cleaned: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise HookConfigError(f"{field_name} 的每一项必须是非空字符串")
        cleaned.append(item.strip())
    if len(cleaned) > max_items:
        raise HookConfigError(f"{field_name} 最多允许 {max_items} 项")
    return tuple(dict.fromkeys(cleaned))


def _compile_patterns(raw: Any, *, field_name: str) -> tuple[str, ...]:
    patterns = _str_tuple(raw, field_name=field_name, max_items=16)
    for pat in patterns:
        try:
            re.compile(pat)
        except re.error as exc:
            raise HookConfigError(f"{field_name} 包含无效正则表达式 {pat!r}：{exc}") from exc
    return patterns


def _parse_numeric_bounds(raw: Any) -> tuple[NumericBound, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise HookConfigError("numeric_bounds 必须是列表")
    bounds: list[NumericBound] = []
    for item in raw:
        if not isinstance(item, Mapping):
            raise HookConfigError("numeric_bounds 的每一项必须是对象")
        unknown = set(item.keys()) - {"field", "min", "max", "min_value", "max_value"}
        if unknown:
            raise HookConfigError(f"numeric_bounds 含未知字段：{', '.join(sorted(unknown))}")
        field = str(item.get("field") or "").strip()
        if not field:
            raise HookConfigError("numeric_bounds[].field 不能为空")
        raw_min = item.get("min", item.get("min_value"))
        raw_max = item.get("max", item.get("max_value"))
        min_v: float | None = None
        max_v: float | None = None
        if raw_min is not None:
            if isinstance(raw_min, bool) or not isinstance(raw_min, (int, float)):
                raise HookConfigError(f"numeric_bounds.{field}.min 必须是数字")
            min_v = float(raw_min)
        if raw_max is not None:
            if isinstance(raw_max, bool) or not isinstance(raw_max, (int, float)):
                raise HookConfigError(f"numeric_bounds.{field}.max 必须是数字")
            max_v = float(raw_max)
        if min_v is not None and max_v is not None and min_v > max_v:
            raise HookConfigError(f"numeric_bounds.{field} 的 min 不能大于 max")
        bounds.append(NumericBound(field=field, min_value=min_v, max_value=max_v))
    return tuple(bounds)


def _parse_allowed_values(raw: Any) -> tuple[tuple[str, tuple[str, ...]], ...]:
    if raw is None:
        return ()
    if not isinstance(raw, Mapping):
        raise HookConfigError("allowed_values 必须是 字段名 -> 允许值列表 的映射对象")
    pairs: list[tuple[str, tuple[str, ...]]] = []
    for k, v in raw.items():
        if not isinstance(k, str) or not k.strip():
            raise HookConfigError("allowed_values 的键必须是非空参数名")
        vals = _str_tuple(v, field_name=f"allowed_values.{k}", max_items=64)
        if not vals:
            raise HookConfigError(f"allowed_values.{k} 不能为空列表")
        pairs.append((k.strip(), vals))
    return tuple(pairs)


def parse_session_hooks(raw: Mapping[str, Any] | None) -> SessionHooksConfig:
    """解析并强校验会话级确定性生命周期 Hooks。"""
    if raw is None:
        return SessionHooksConfig()
    if not isinstance(raw, Mapping):
        raise HookConfigError("hooks 配置必须是 JSON 对象")

    unknown_top = set(raw.keys()) - {"before_tool", "after_tool", "before_finish"}
    if unknown_top:
        raise HookConfigError(f"hooks 含未知阶段字段：{', '.join(sorted(unknown_top))}")

    # 1. before_tool
    before_list: list[ToolGuardHook] = []
    raw_before = raw.get("before_tool")
    if raw_before is not None:
        if not isinstance(raw_before, (list, tuple)):
            raise HookConfigError("hooks.before_tool 必须是数组")
        if len(raw_before) > MAX_HOOK_RULES_PER_STAGE:
            raise HookConfigError(f"hooks.before_tool 最多支持 {MAX_HOOK_RULES_PER_STAGE} 条规则")
        for idx, item in enumerate(raw_before):
            if not isinstance(item, Mapping):
                raise HookConfigError(f"hooks.before_tool[{idx}] 必须是对象")
            unknown = set(item.keys()) - {
                "tool_pattern",
                "required_args",
                "numeric_bounds",
                "allowed_values",
                "forbidden_patterns",
                "message",
            }
            if unknown:
                raise HookConfigError(
                    f"hooks.before_tool[{idx}] 含未知字段：{', '.join(sorted(unknown))}"
                )
            pat = str(item.get("tool_pattern") or "").strip()
            if not pat:
                raise HookConfigError(f"hooks.before_tool[{idx}].tool_pattern 不能为空")
            msg = item.get("message", "")
            if not isinstance(msg, str):
                raise HookConfigError(f"hooks.before_tool[{idx}].message 必须是字符串")
            before_list.append(
                ToolGuardHook(
                    tool_pattern=pat,
                    required_args=_str_tuple(
                        item.get("required_args"),
                        field_name=f"hooks.before_tool[{idx}].required_args",
                    ),
                    numeric_bounds=_parse_numeric_bounds(item.get("numeric_bounds")),
                    allowed_values=_parse_allowed_values(item.get("allowed_values")),
                    forbidden_patterns=_compile_patterns(
                        item.get("forbidden_patterns"),
                        field_name=f"hooks.before_tool[{idx}].forbidden_patterns",
                    ),
                    message=msg.strip(),
                )
            )

    # 2. after_tool
    after_list: list[AfterToolHook] = []
    raw_after = raw.get("after_tool")
    if raw_after is not None:
        if not isinstance(raw_after, (list, tuple)):
            raise HookConfigError("hooks.after_tool 必须是数组")
        if len(raw_after) > MAX_HOOK_RULES_PER_STAGE:
            raise HookConfigError(f"hooks.after_tool 最多支持 {MAX_HOOK_RULES_PER_STAGE} 条规则")
        for idx, item in enumerate(raw_after):
            if not isinstance(item, Mapping):
                raise HookConfigError(f"hooks.after_tool[{idx}] 必须是对象")
            unknown = set(item.keys()) - {"tool_pattern", "redact_pii", "max_output_chars"}
            if unknown:
                raise HookConfigError(
                    f"hooks.after_tool[{idx}] 含未知字段：{', '.join(sorted(unknown))}"
                )
            pat = str(item.get("tool_pattern") or "").strip()
            if not pat:
                raise HookConfigError(f"hooks.after_tool[{idx}].tool_pattern 不能为空")
            redact_pii = item.get("redact_pii", False)
            if not isinstance(redact_pii, bool):
                raise HookConfigError(f"hooks.after_tool[{idx}].redact_pii 必须是布尔值")
            max_chars = item.get("max_output_chars")
            if max_chars is not None:
                if (
                    isinstance(max_chars, bool)
                    or not isinstance(max_chars, int)
                    or not (MIN_AFTER_TOOL_CHARS <= max_chars <= MAX_AFTER_TOOL_CHARS)
                ):
                    raise HookConfigError(
                        f"hooks.after_tool[{idx}].max_output_chars 必须在 "
                        f"{MIN_AFTER_TOOL_CHARS}..{MAX_AFTER_TOOL_CHARS} 范围内"
                    )
            after_list.append(
                AfterToolHook(
                    tool_pattern=pat,
                    redact_pii=redact_pii,
                    max_output_chars=max_chars,
                )
            )

    # 3. before_finish
    finish_gate: FinishGateHook | None = None
    raw_finish = raw.get("before_finish")
    if raw_finish is not None:
        if not isinstance(raw_finish, Mapping):
            raise HookConfigError("hooks.before_finish 必须是对象")
        unknown = set(raw_finish.keys()) - {
            "required_tools",
            "require_json",
            "required_json_fields",
            "forbidden_patterns",
            "max_retries",
            "on_exhausted",
        }
        if unknown:
            raise HookConfigError(f"hooks.before_finish 含未知字段：{', '.join(sorted(unknown))}")
        req_json = raw_finish.get("require_json", False)
        if not isinstance(req_json, bool):
            raise HookConfigError("hooks.before_finish.require_json 必须是布尔值")
        max_retries = raw_finish.get("max_retries", 2)
        if (
            isinstance(max_retries, bool)
            or not isinstance(max_retries, int)
            or not (0 <= max_retries <= MAX_FINISH_GATE_RETRIES)
        ):
            raise HookConfigError(
                f"hooks.before_finish.max_retries 必须在 0..{MAX_FINISH_GATE_RETRIES} 范围内"
            )
        on_exhausted = raw_finish.get("on_exhausted", "fail")
        if on_exhausted not in ("fail", "allow"):
            raise HookConfigError("hooks.before_finish.on_exhausted 只允许 fail 或 allow")
        finish_gate = FinishGateHook(
            required_tools=_str_tuple(
                raw_finish.get("required_tools"),
                field_name="hooks.before_finish.required_tools",
            ),
            require_json=req_json,
            required_json_fields=_str_tuple(
                raw_finish.get("required_json_fields"),
                field_name="hooks.before_finish.required_json_fields",
            ),
            forbidden_patterns=_compile_patterns(
                raw_finish.get("forbidden_patterns"),
                field_name="hooks.before_finish.forbidden_patterns",
            ),
            max_retries=max_retries,
            on_exhausted=on_exhausted,
        )

    return SessionHooksConfig(
        before_tool=tuple(before_list),
        after_tool=tuple(after_list),
        before_finish=finish_gate,
    )
