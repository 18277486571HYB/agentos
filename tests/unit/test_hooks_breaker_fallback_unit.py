"""确定性生命周期 Hooks、死循环熔断与备用模型 Fallback 链单元测试。"""

from __future__ import annotations

import pytest

from agentos.domain.hooks import HookConfigError, parse_session_hooks
from agentos.domain.runtime_policy import RuntimePolicyError, parse_runtime_policy
from agentos.runtime.hook_evaluator import (
    apply_after_tool,
    evaluate_before_finish,
    evaluate_before_tool,
)


def test_parse_session_hooks_validation_and_subagent_projection() -> None:
    """验证 Hooks 解析校验以及 for_subagent() 保留工具级规则并剥离 before_finish。"""
    cfg = parse_session_hooks(
        {
            "before_tool": [
                {
                    "tool_pattern": "finance.*",
                    "required_args": ["account", "amount"],
                    "numeric_bounds": [{"field": "amount", "min": 0.01, "max": 50000}],
                    "allowed_values": {"currency": ["CNY", "USD"]},
                    "forbidden_patterns": [r"DROP\s+TABLE"],
                    "message": "超限拦截",
                }
            ],
            "after_tool": [
                {"tool_pattern": "*", "redact_pii": True, "max_output_chars": 500},
            ],
            "before_finish": {
                "required_tools": ["risk.check"],
                "require_json": True,
                "required_json_fields": ["status", "summary"],
                "max_retries": 2,
                "on_exhausted": "fail",
            },
        }
    )
    assert len(cfg.before_tool) == 1
    assert len(cfg.after_tool) == 1
    assert cfg.before_finish is not None

    child_cfg = cfg.for_subagent()
    assert child_cfg.before_tool == cfg.before_tool
    assert child_cfg.after_tool == cfg.after_tool
    assert child_cfg.before_finish is None

    with pytest.raises(HookConfigError, match="无效正则表达式"):
        parse_session_hooks(
            {"before_tool": [{"tool_pattern": "*", "forbidden_patterns": ["[unclosed"]}]}
        )

    with pytest.raises(HookConfigError, match="未知阶段字段"):
        parse_session_hooks({"on_error": {}})


def test_hook_evaluator_before_after_and_finish_gate() -> None:
    """验证 HookEvaluator 三个阶段的确定性拦截、脱敏/裁剪与 JSON 验收门禁。"""
    cfg = parse_session_hooks(
        {
            "before_tool": [
                {
                    "tool_pattern": "finance.transfer",
                    "required_args": ["account_id", "amount"],
                    "numeric_bounds": [{"field": "amount", "min": 1, "max": 10000}],
                    "allowed_values": {"currency": ["CNY"]},
                    "forbidden_patterns": [r"blacklist"],
                }
            ],
            "after_tool": [{"tool_pattern": "crm.*", "redact_pii": True, "max_output_chars": 260}],
            "before_finish": {
                "required_tools": ["risk.check"],
                "require_json": True,
                "required_json_fields": ["decision", "reason"],
                "forbidden_patterns": [r"TODO"],
            },
        }
    )

    # 1. before_tool 各类拒绝场景
    d_missing = evaluate_before_tool(cfg, tool_name="finance.transfer", args={"amount": 100})
    assert not d_missing.allowed and "account_id" in d_missing.reason

    d_over = evaluate_before_tool(
        cfg,
        tool_name="finance.transfer",
        args={"account_id": "A1", "amount": 99999, "currency": "CNY"},
    )
    assert not d_over.allowed and "上限" in d_over.reason

    d_enum = evaluate_before_tool(
        cfg,
        tool_name="finance.transfer",
        args={"account_id": "A1", "amount": 100, "currency": "EUR"},
    )
    assert not d_enum.allowed and "枚举" in d_enum.reason

    d_pat = evaluate_before_tool(
        cfg,
        tool_name="finance.transfer",
        args={"account_id": "blacklist-01", "amount": 100, "currency": "CNY"},
    )
    assert not d_pat.allowed and "禁止模式" in d_pat.reason

    assert evaluate_before_tool(
        cfg,
        tool_name="finance.transfer",
        args={"account_id": "A1", "amount": 500, "currency": "CNY"},
    ).allowed

    # 2. after_tool 脱敏 + 截断
    long_raw = "客户手机 13800138000，密钥 sk-abcdefghij12345678 " + ("x" * 400)
    redacted, changed = apply_after_tool(cfg, tool_name="crm.query", output=long_raw)
    assert changed is True
    assert "13800138000" not in redacted
    assert "sk-abcdefghij12345678" not in redacted
    assert "[已脱敏:PHONE]" in redacted
    assert "裁剪至 260 字符" in redacted

    # 3. before_finish 验收门禁
    assert cfg.before_finish is not None
    assert not evaluate_before_finish(
        cfg.before_finish,
        final_output='{"decision":"ok","reason":"done"}',
        succeeded_tools=set(),
    ).allowed
    assert not evaluate_before_finish(
        cfg.before_finish,
        final_output="not json",
        succeeded_tools={"risk.check"},
    ).allowed
    assert not evaluate_before_finish(
        cfg.before_finish,
        final_output='{"decision":"ok","reason":""}',
        succeeded_tools={"risk.check"},
    ).allowed
    assert not evaluate_before_finish(
        cfg.before_finish,
        final_output='```json\n{"decision":"ok","reason":"TODO"}\n```',
        succeeded_tools={"risk.check"},
    ).allowed
    assert evaluate_before_finish(
        cfg.before_finish,
        final_output='```json\n{"decision":"pass","reason":"verified"}\n```',
        succeeded_tools={"risk.check"},
    ).allowed


def test_runtime_policy_breaker_and_fallback_models_validation() -> None:
    """验证 runtime_policy 与 LoopConfig 对硬熔断偏移及备用模型链的强校验。"""
    cfg = parse_runtime_policy(
        {
            "repeat_tool_call_threshold": 3,
            "repeat_tool_call_breaker_offset": 2,
            "fallback_models": ["claude-3-7-sonnet", "deepseek-chat", "claude-3-7-sonnet"],
        }
    )
    assert cfg.repeat_tool_call_breaker_offset == 2
    assert cfg.fallback_models == ("claude-3-7-sonnet", "deepseek-chat")

    with pytest.raises(RuntimePolicyError, match="fallback_models"):
        parse_runtime_policy({"fallback_models": ["m1", "m2", "m3", "m4", "m5", "m6"]})

    with pytest.raises(RuntimePolicyError, match="repeat_tool_call_breaker_offset"):
        parse_runtime_policy({"repeat_tool_call_breaker_offset": -1})
