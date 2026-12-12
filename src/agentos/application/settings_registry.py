"""可变设置（Settings）的键注册表与校验规则。

规则：
- 只依赖 stdlib 与领域 Catalog；不接触数据库、Redis、HTTP 或任何框架。
- 这里是「哪些设置可以改、值域是什么」的唯一声明点：SettingsResolver 读取、
  路由写入、单元测试都以此为事实源。
- Catalog 是上界；本层只在上界之内做收紧校验，绝不接受扩大能力的值。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from agentos.capability.attachment_catalog import AttachmentCatalog
from agentos.domain.loop import LoopConfig
from agentos.domain.ports_settings import SettingsSnapshot

# 元组类型仅在注解期使用，避免与 bootstrap.config 形成运行期循环依赖。
if TYPE_CHECKING:
    from agentos.bootstrap.config import AppConfig

# 附件设置的代码默认值；bootstrap.config 也从此处引用，消除两处常量漂移。
DEFAULT_ATTACHMENT_MAX_BYTES = 20 * 1024 * 1024
ATTACHMENT_MAX_BYTES_FLOOR = 1024
ATTACHMENT_MAX_BYTES_CEILING = 512 * 1024 * 1024


class SettingKind(StrEnum):
    """设置值的存储类型，决定 JSONB 值的解析方式。"""

    INT = "int"
    BOOL = "bool"
    STRING = "string"
    STRING_SET = "string_set"
    JSON = "json"


class SettingsKey(StrEnum):
    """可运行期修改的设置键。新增键只能追加，不得修改或删除已有值。"""

    ATTACHMENT_MAX_BYTES = "attachment.max_bytes"
    ATTACHMENT_ALLOWED_EXTENSIONS = "attachment.allowed_extensions"
    ATTACHMENT_NATIVE_IMAGES_ENABLED = "attachment.native_images_enabled"
    # 租户配额（套餐能力的执行侧）：0 表示不限制。
    QUOTA_TOKEN_LIMIT_PER_HOUR = "quota.token_limit_per_hour"
    QUOTA_TOOL_CALLS_LIMIT_PER_HOUR = "quota.tool_calls_limit_per_hour"
    QUOTA_MAX_INFLIGHT_TASKS = "quota.max_inflight_tasks"
    # 工具执行审批（human-in-the-loop）：高危工具执行前等人批准。
    # none = 关闭；high_only = HIGH/CRITICAL 停下问；medium_up = MEDIUM 及以上都问。
    APPROVAL_POLICY = "approval.policy"
    APPROVAL_TIMEOUT_SECONDS = "approval.timeout_seconds"
    # AgentOS 默认运行策略（窗口极限、Token 预算、压缩比例、步数与工具超时等）。
    RUNTIME_DEFAULT_POLICY = "runtime.default_policy"


@dataclass(frozen=True, slots=True)
class SettingDescriptor:
    """单个设置的元数据；default 为「文件层默认」（来自 `.env`，缺省即代码默认）。

    其语义是「数据库无对应行时的有效默认值」；allowed_extensions 的 default 为
    None 表示「未配置 → 回落 Catalog 全集」。
    """

    key: str
    kind: SettingKind
    description: str
    default: Any


@dataclass(frozen=True, slots=True)
class SettingsDefaults:
    """附件设置的文件层默认值；由 bootstrap.config 从 `.env` 构造。

    是「数据库数据丢失 / 全新环境」时的兜底依据：解析器与写入服务用它替代写死常量，
    使默认值可只改配置文件（`.env`）调整，无需重新发布代码。Catalog 仍是上界——
    allowed_extensions 非空时必须落在 Catalog 内（由 AppConfig.validate 启动期强制）。
    """

    max_bytes: int
    # None 表示「未配置」，有效值回落 Catalog 全集。
    allowed_extensions: tuple[str, ...] | None
    native_images_enabled: bool
    quota_token_limit_per_hour: int = 0
    quota_tool_calls_limit_per_hour: int = 0
    quota_max_inflight_tasks: int = 0
    approval_policy: str = "none"
    approval_timeout_seconds: int = 900
    runtime_default_policy: dict[str, Any] = field(default_factory=dict)

    @staticmethod
    def default_runtime_policy_dict() -> dict[str, Any]:
        """返回 LoopConfig 默认参数字典，供未覆盖时展示与校验基准。"""
        base = LoopConfig()
        return {
            "max_steps": base.max_steps,
            "max_tokens_per_step": base.max_tokens_per_step,
            "tool_timeout_seconds": base.tool_timeout_seconds,
            "context_window_tokens": base.context_window_tokens,
            "context_output_reserve_tokens": base.context_output_reserve_tokens,
            "context_safety_margin_tokens": base.context_safety_margin_tokens,
            "context_compression_trigger_ratio": base.context_compression_trigger_ratio,
            "context_compression_target_ratio": base.context_compression_target_ratio,
            "context_recent_tokens": base.context_recent_tokens,
            "context_summary_max_chars": base.context_summary_max_chars,
            "context_summary_max_tokens": base.context_summary_max_tokens,
            "context_summary_input_tokens": base.context_summary_input_tokens,
            "context_compression_max_attempts": base.context_compression_max_attempts,
            "context_retrieval_top_k": base.context_retrieval_top_k,
            "context_recent_window": base.context_recent_window,
            "repeat_tool_call_threshold": base.repeat_tool_call_threshold,
            "repeat_tool_call_breaker_offset": base.repeat_tool_call_breaker_offset,
            "fallback_models": list(base.fallback_models),
            "tool_injection_budget_bytes": base.tool_injection_budget_bytes,
            "tool_search_top_k": base.tool_search_top_k,
            "context_summary_budget_tokens": base.context_summary_budget_tokens,
            "context_retrieval_budget_tokens": base.context_retrieval_budget_tokens,
            "context_recent_window_budget_tokens": base.context_recent_window_budget_tokens,
            "max_spawn_depth": base.max_spawn_depth,
            "max_subagents_per_task": base.max_subagents_per_task,
            "subagent_fast_model": base.subagent_fast_model,
            "subagent_strong_model": base.subagent_strong_model,
        }

    @classmethod
    def from_config(cls, config: AppConfig) -> SettingsDefaults:
        """从进程配置取值；空集合一律归一为 None，确保「未配置」的唯一表示。"""
        allowed = tuple(config.attachment_allowed_extensions) or None
        return cls(
            max_bytes=config.attachment_max_bytes,
            allowed_extensions=allowed,
            native_images_enabled=config.attachment_native_images_enabled,
            quota_token_limit_per_hour=config.quota_token_limit_per_hour,
            quota_tool_calls_limit_per_hour=config.quota_tool_calls_limit_per_hour,
            quota_max_inflight_tasks=config.quota_max_inflight_tasks,
            approval_policy=config.approval_policy,
            approval_timeout_seconds=config.approval_timeout_seconds,
        )

    def descriptors(self) -> dict[str, SettingDescriptor]:
        """用本默认值构造设置表；kind 与 description 与键一一对应，保持稳定。"""
        return {
            SettingsKey.ATTACHMENT_MAX_BYTES: SettingDescriptor(
                key=SettingsKey.ATTACHMENT_MAX_BYTES,
                kind=SettingKind.INT,
                description="单个附件允许的最大字节数",
                default=self.max_bytes,
            ),
            SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS: SettingDescriptor(
                key=SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS,
                kind=SettingKind.STRING_SET,
                description="允许的附件扩展名（必须是 Catalog 子集，不能扩大）",
                default=self.allowed_extensions,
            ),
            SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED: SettingDescriptor(
                key=SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED,
                kind=SettingKind.BOOL,
                description="是否允许图片随消息原生发送（关闭后仅能走 document 工具）",
                default=self.native_images_enabled,
            ),
            SettingsKey.QUOTA_TOKEN_LIMIT_PER_HOUR: SettingDescriptor(
                key=SettingsKey.QUOTA_TOKEN_LIMIT_PER_HOUR,
                kind=SettingKind.INT,
                description="每租户每小时 token 上限；0 表示不限制",
                default=self.quota_token_limit_per_hour,
            ),
            SettingsKey.QUOTA_TOOL_CALLS_LIMIT_PER_HOUR: SettingDescriptor(
                key=SettingsKey.QUOTA_TOOL_CALLS_LIMIT_PER_HOUR,
                kind=SettingKind.INT,
                description="每租户每小时工具调用次数上限；0 表示不限制",
                default=self.quota_tool_calls_limit_per_hour,
            ),
            SettingsKey.QUOTA_MAX_INFLIGHT_TASKS: SettingDescriptor(
                key=SettingsKey.QUOTA_MAX_INFLIGHT_TASKS,
                kind=SettingKind.INT,
                description="每租户同时未结束的任务数上限（跨副本，数据库口径）；0 表示不限制",
                default=self.quota_max_inflight_tasks,
            ),
            SettingsKey.APPROVAL_POLICY: SettingDescriptor(
                key=SettingsKey.APPROVAL_POLICY,
                kind=SettingKind.STRING,
                description="工具执行审批策略：none=关闭，high_only=仅高危(HIGH/CRITICAL)审批，medium_up=中风险及以上均审批",
                default=self.approval_policy,
            ),
            SettingsKey.APPROVAL_TIMEOUT_SECONDS: SettingDescriptor(
                key=SettingsKey.APPROVAL_TIMEOUT_SECONDS,
                kind=SettingKind.INT,
                description="审批单等待人工决策的截止时长（秒）；超时自动过期，模型收到拒绝反馈",
                default=self.approval_timeout_seconds,
            ),
            SettingsKey.RUNTIME_DEFAULT_POLICY: SettingDescriptor(
                key=SettingsKey.RUNTIME_DEFAULT_POLICY,
                kind=SettingKind.JSON,
                description=(
                    "AgentOS 默认运行策略（窗口极限、Token 分区预算、压缩比例、步数与工具护栏）；"
                    "修改后立即对后续新任务生效，单会话显式配置优先"
                ),
                default=(
                    dict(self.runtime_default_policy)
                    if self.runtime_default_policy
                    else self.default_runtime_policy_dict()
                ),
            ),
        }

    def snapshot(self, catalog: AttachmentCatalog) -> SettingsSnapshot:
        """本默认值对应的有效快照，供运行期「设置系统不可用」时兜底。"""
        if self.allowed_extensions is None:
            allowed = catalog.extensions()
        else:
            allowed = frozenset(self.allowed_extensions) & catalog.extensions()
        return SettingsSnapshot(
            max_bytes=self.max_bytes,
            allowed_extensions=allowed,
            native_images_enabled=self.native_images_enabled,
            quota_token_limit_per_hour=self.quota_token_limit_per_hour,
            quota_tool_calls_limit_per_hour=self.quota_tool_calls_limit_per_hour,
            quota_max_inflight_tasks=self.quota_max_inflight_tasks,
            approval_policy=self.approval_policy,
            approval_timeout_seconds=self.approval_timeout_seconds,
            runtime_default_policy=dict(self.runtime_default_policy),
        )


# 由代码默认构造的模块级设置表；组合根用 SettingsDefaults.from_config 覆盖为文件默认。
SETTING_DESCRIPTORS: dict[str, SettingDescriptor] = SettingsDefaults(
    max_bytes=DEFAULT_ATTACHMENT_MAX_BYTES,
    allowed_extensions=None,
    native_images_enabled=True,
).descriptors()


class SettingValidationError(ValueError):
    """设置值非法；错误信息面向运维，可安全展示（不含敏感数据）。"""


def parse_value(descriptor: SettingDescriptor, raw: Any) -> Any:
    """把存储在 JSONB 中的原始值解析为强类型值；类型不符时抛出。"""
    if descriptor.kind is SettingKind.INT:
        if isinstance(raw, bool) or not isinstance(raw, int):
            raise SettingValidationError(f"{descriptor.key} 必须是整数")
        return raw
    if descriptor.kind is SettingKind.BOOL:
        if not isinstance(raw, bool):
            raise SettingValidationError(f"{descriptor.key} 必须是布尔值")
        return raw
    if descriptor.kind is SettingKind.STRING:
        if not isinstance(raw, str):
            raise SettingValidationError(f"{descriptor.key} 必须是字符串")
        return raw
    if descriptor.kind is SettingKind.JSON:
        if isinstance(raw, str):
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as exc:
                raise SettingValidationError(f"{descriptor.key} 必须是合法的 JSON 对象") from exc
            if not isinstance(parsed, dict):
                raise SettingValidationError(f"{descriptor.key} 必须是 JSON 对象")
            return parsed
        if not isinstance(raw, dict):
            raise SettingValidationError(f"{descriptor.key} 必须是 JSON 对象")
        return dict(raw)
    # STRING_SET：存储为扩展名列表，统一规范化为有序小写集合。
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, list) or not all(isinstance(item, str) for item in raw):
        raise SettingValidationError(f"{descriptor.key} 必须是字符串列表")
    return tuple(sorted({item.lstrip(".").lower() for item in raw if item.strip()}))


def validate_value(key: str, value: Any, catalog: AttachmentCatalog) -> None:
    """按键做值域 / 子集校验；非法时抛出 SettingValidationError。

    Catalog 是能力上界：allowed_extensions 必须是 Catalog 的（非空）子集，
    任何试图引入 Catalog 之外的扩展名的写入都必须被拒绝。
    """
    if key == SettingsKey.ATTACHMENT_MAX_BYTES:
        if isinstance(value, bool) or not isinstance(value, int):
            raise SettingValidationError("attachment.max_bytes 必须是整数")
        if not ATTACHMENT_MAX_BYTES_FLOOR <= value <= ATTACHMENT_MAX_BYTES_CEILING:
            raise SettingValidationError(
                f"attachment.max_bytes 必须在 {ATTACHMENT_MAX_BYTES_FLOOR} 与 "
                f"{ATTACHMENT_MAX_BYTES_CEILING} 之间"
            )
        return
    if key == SettingsKey.ATTACHMENT_ALLOWED_EXTENSIONS:
        if not isinstance(value, (list, tuple)) or not value:
            raise SettingValidationError("attachment.allowed_extensions 不能为空")
        extensions = {str(item).lstrip(".").lower() for item in value if str(item).strip()}
        if not extensions:
            raise SettingValidationError("attachment.allowed_extensions 不能为空")
        unknown = catalog.unknown_extensions(extensions)
        if unknown:
            raise SettingValidationError(
                f"扩展名不在平台 Catalog 中，无法通过配置启用：{'、'.join(unknown)}"
            )
        return
    if key == SettingsKey.ATTACHMENT_NATIVE_IMAGES_ENABLED:
        if not isinstance(value, bool):
            raise SettingValidationError("attachment.native_images_enabled 必须是布尔值")
        return
    if key in (
        SettingsKey.QUOTA_TOKEN_LIMIT_PER_HOUR,
        SettingsKey.QUOTA_TOOL_CALLS_LIMIT_PER_HOUR,
    ):
        if isinstance(value, bool) or not isinstance(value, int):
            raise SettingValidationError(f"{key} 必须是整数")
        if not 0 <= value <= 1_000_000_000:
            raise SettingValidationError(f"{key} 必须在 0 与 1000000000 之间")
        return
    if key == SettingsKey.QUOTA_MAX_INFLIGHT_TASKS:
        if isinstance(value, bool) or not isinstance(value, int):
            raise SettingValidationError("quota.max_inflight_tasks 必须是整数")
        if not 0 <= value <= 10_000:
            raise SettingValidationError("quota.max_inflight_tasks 必须在 0 与 10000 之间")
        return
    if key == SettingsKey.APPROVAL_POLICY:
        if not isinstance(value, str) or value not in ("none", "high_only", "medium_up"):
            raise SettingValidationError("approval.policy 只允许 none / high_only / medium_up")
        return
    if key == SettingsKey.APPROVAL_TIMEOUT_SECONDS:
        if isinstance(value, bool) or not isinstance(value, int):
            raise SettingValidationError("approval.timeout_seconds 必须是整数")
        if not 30 <= value <= 86_400:
            raise SettingValidationError("approval.timeout_seconds 必须在 30 与 86400 之间")
        return
    if key == SettingsKey.RUNTIME_DEFAULT_POLICY:
        if not isinstance(value, dict):
            raise SettingValidationError("runtime.default_policy 必须是 JSON 对象")
        from agentos.domain.runtime_policy import RuntimePolicyError, parse_runtime_policy

        try:
            parse_runtime_policy(value, base=LoopConfig())
        except (RuntimePolicyError, ValueError) as exc:
            raise SettingValidationError(f"runtime.default_policy 校验失败：{exc}") from exc
        return
    raise SettingValidationError(f"未知设置键：{key}")
