"""Session ``runtime_policy`` 到 ``LoopConfig`` 的唯一解析入口。

三个调用方（Worker 的 PersistentAgentLoop、本地 Console、Session 创建/更新时的
校验）必须用同一套规则解释同一份配置：否则一份 Session 在 API 侧校验通过、
到 Worker 里才发现非法，任务会以泛化「执行异常」失败。

解析规则：
- 未知字段直接拒绝，不静默忽略拼错的键。
- 拒绝 bool、非整数浮点、字符串数字等隐式转换——配置错误应当在写入
  Session 时就暴露。
- 旧字段 ``context_max_tokens``（输入预算）与 ``context_recent_turns`` 继续
  可用：前者折算成窗口 = 输入预算 + 输出预留 + 安全余量，后者改名不改义。
  新旧字段同时出现视为冲突。
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import fields
from typing import Any

from agentos.domain.loop import LoopConfig


class RuntimePolicyError(ValueError):
    """``runtime_policy`` 内容不合法。"""


# 旧字段 → 新字段；语义不变，只改名。
_ALIASES: dict[str, str] = {
    "context_recent_turns": "context_recent_window",
}

# 旧字段：表示单次请求的输入预算（token），而非模型总窗口。
_LEGACY_INPUT_BUDGET = "context_max_tokens"

_FLOAT_FIELDS = frozenset(
    {
        "tool_timeout_seconds",
        "context_compression_trigger_ratio",
        "context_compression_target_ratio",
    }
)

_nullable_int_fields = frozenset({"context_recent_tokens"})
_STR_FIELDS = frozenset({"subagent_fast_model", "subagent_strong_model"})
_STR_LIST_FIELDS = frozenset({"fallback_models"})

_FIELD_NAMES = frozenset(field.name for field in fields(LoopConfig))


def parse_runtime_policy(
    policy: Mapping[str, Any] | None,
    *,
    base: LoopConfig | None = None,
) -> LoopConfig:
    """把 Session 的 ``runtime_policy`` 解析成 ``LoopConfig``。

    ``base`` 提供未在 policy 中出现字段的取值（来自 AppConfig 的进程级默认）；
    缺省时用 ``LoopConfig`` 的代码默认值。
    """
    defaults = base or LoopConfig()
    if policy is None:
        return defaults
    if not isinstance(policy, Mapping):
        raise RuntimePolicyError("runtime_policy 必须是对象")

    values: dict[str, Any] = {}
    legacy_budget: int | None = None
    for raw_key, raw_value in policy.items():
        if not isinstance(raw_key, str):
            raise RuntimePolicyError(f"runtime_policy 的键必须是字符串：{raw_key!r}")
        if raw_key == _LEGACY_INPUT_BUDGET:
            legacy_budget = _as_int(raw_key, raw_value)
            continue
        key = _ALIASES.get(raw_key, raw_key)
        if key not in _FIELD_NAMES:
            raise RuntimePolicyError(f"runtime_policy 含未知字段：{raw_key}")
        if key in values:
            raise RuntimePolicyError(f"runtime_policy 同时设置了 {raw_key} 及其别名")
        values[key] = _coerce(key, raw_value)

    if legacy_budget is not None:
        if "context_window_tokens" in values:
            raise RuntimePolicyError(
                "context_max_tokens 与 context_window_tokens 不能同时设置："
                "前者是输入预算，后者是模型总窗口"
            )
        values["context_window_tokens"] = (
            legacy_budget
            + _resolve(defaults, values, "context_output_reserve_tokens")
            + _resolve(defaults, values, "context_safety_margin_tokens")
        )

    merged = {
        field.name: values.get(field.name, getattr(defaults, field.name))
        for field in fields(LoopConfig)
    }
    try:
        return LoopConfig(**merged)
    except ValueError as exc:
        raise RuntimePolicyError(str(exc)) from exc


def _resolve(defaults: LoopConfig, values: dict[str, Any], name: str) -> int:
    return int(values.get(name, getattr(defaults, name)))


def _coerce(key: str, value: Any) -> Any:
    if key in _STR_LIST_FIELDS:
        if value is None:
            return ()
        if not isinstance(value, (list, tuple)):
            raise RuntimePolicyError(f"runtime_policy.{key} 必须是字符串列表")
        items: list[str] = []
        for idx, item in enumerate(value):
            if not isinstance(item, str) or not item.strip():
                raise RuntimePolicyError(f"runtime_policy.{key}[{idx}] 必须是非空字符串")
            items.append(item.strip())
        return tuple(dict.fromkeys(items))
    if key in _STR_FIELDS:
        if value is None:
            return ""
        if isinstance(value, str):
            return value.strip()
        raise RuntimePolicyError(f"runtime_policy.{key} 必须是字符串")
    if isinstance(value, bool):
        raise RuntimePolicyError(f"runtime_policy.{key} 不接受布尔值")
    if key in _FLOAT_FIELDS:
        if isinstance(value, (int, float)):
            return float(value)
        raise RuntimePolicyError(f"runtime_policy.{key} 必须是数字")
    if key in _nullable_int_fields and value is None:
        return None
    return _as_int(key, value)


def _as_int(key: str, value: Any) -> int:
    if isinstance(value, bool):
        raise RuntimePolicyError(f"runtime_policy.{key} 不接受布尔值")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise RuntimePolicyError(f"runtime_policy.{key} 必须是整数")
