"""Agent Loop 的领域类型：消息、工具调用、工具结果与循环配置。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal

DeltaKind = Literal["content", "reasoning"]
DeltaCallback = Callable[[DeltaKind, str], Awaitable[None]]

# ── 商业级运行参数上限 ──────────────────────────────────────────────────
# Session 的 runtime_policy 由调用方提交；这些上限保证单租户无法通过
# 极端配置放大模型与 Worker 成本。取值为「足够覆盖真实业务、明显低于
# 可造成成本事故」的保守值，需要更大时改代码而不是开放给租户。
MAX_STEPS_LIMIT = 200
MAX_TOKENS_PER_STEP_LIMIT = 32_000
MAX_TOOL_TIMEOUT_SECONDS = 600.0
MAX_CONTEXT_WINDOW_TOKENS = 2_000_000
MAX_CONTEXT_OUTPUT_RESERVE_TOKENS = 128_000
MAX_CONTEXT_SAFETY_MARGIN_TOKENS = 128_000
MAX_CONTEXT_SUMMARY_CHARS = 200_000
MAX_CONTEXT_SUMMARY_TOKENS = 32_000
MAX_CONTEXT_SUMMARY_INPUT_TOKENS = 2_000_000
MAX_CONTEXT_RETRIEVAL_TOP_K = 50
MAX_CONTEXT_RECENT_WINDOW = 200
MAX_REPEAT_TOOL_CALL_THRESHOLD = 50
MAX_REPEAT_BREAKER_OFFSET = 10
MAX_FALLBACK_MODELS = 5
MAX_TOOL_INJECTION_BUDGET_BYTES = 1_048_576
MAX_TOOL_SEARCH_TOP_K = 50
MAX_CONTEXT_SUMMARY_BUDGET_TOKENS = 64_000
MAX_CONTEXT_RETRIEVAL_BUDGET_TOKENS = 128_000
MAX_CONTEXT_RECENT_WINDOW_BUDGET_TOKENS = 128_000
MAX_SPAWN_DEPTH_LIMIT = 5
MAX_SUBAGENTS_PER_TASK_LIMIT = 32
MAX_SUBAGENT_MODEL_NAME_CHARS = 128


class MessageRole(StrEnum):
    """消息角色。"""

    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


@dataclass(frozen=True, slots=True)
class ModelMessage:
    """Loop 中单条消息，对应 LLM 对话历史中的一条记录。

    assistant 消息可以携带完整的 tool_calls；tool_call_id 仅在 role=TOOL
    时有意义，用于关联工具调用结果。reasoning_content 和 metadata 用于
    replay 必需的响应元数据，不应被当作用户可见最终答案。
    """

    role: MessageRole
    content: str
    tool_call_id: str | None = None
    tool_calls: tuple[ToolCall, ...] = field(default_factory=tuple)
    reasoning_content: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    # 原生图片附件：随本条消息一并发送给模型（provider 适配为 image_url 块）。
    # 仅承载原始字节与 MIME；不落库、不进上下文预算。无法原生消费的 provider
    # 会忽略它，模型改用工具读取。为空表示本条消息不带图片。
    images: tuple[ImagePart, ...] = field(default_factory=tuple)


@dataclass(frozen=True, slots=True)
class ImagePart:
    """随消息原生发送的图片字节。

    只保留 MIME 与原始字节；不携带文件名等展示信息（展示信息在附件清单里）。
    用 bytes 而非 base64，编码成 base64 的职责放在 provider 适配器内。
    """

    mime_type: str
    content: bytes


@dataclass(frozen=True, slots=True)
class ToolCall:
    """模型请求执行的工具调用。

    id 由模型生成，在单次响应中唯一；执行结果通过相同 id 关联回 ToolResult。
    args 为已解析的 JSON 参数；arguments_json 在 Provider 返回时保留原始
    JSON 字符串，确保 replay/streaming 不会因为解析再序列化而丢失信息。
    """

    id: str
    tool_name: str
    args: dict[str, Any] = field(default_factory=dict)
    call_type: str = "function"
    arguments_json: str | None = None

    @classmethod
    def create(cls, tool_name: str, args: dict[str, Any] | None = None) -> ToolCall:
        """生成带随机 id 的工具调用（供测试或本地 stub 使用）。"""
        return cls(
            id=str(uuid.uuid4()),
            tool_name=tool_name,
            args=args or {},
        )

    def arguments_text(self) -> str:
        """返回发送给兼容 API 的 JSON 参数文本。"""
        if self.arguments_json is not None:
            return self.arguments_json
        return json.dumps(self.args, ensure_ascii=False, separators=(",", ":"))

    def to_payload(self) -> dict[str, Any]:
        """转换为 EventStore 可持久化的 provider-neutral payload。"""
        return {
            "id": self.id,
            "type": self.call_type,
            "name": self.tool_name,
            "arguments": self.args,
            "arguments_json": self.arguments_json,
        }

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ToolCall | None:
        """从新旧事件 payload 还原工具调用；非法条目安全跳过。"""
        raw_id = payload.get("id") or payload.get("tool_call_id")
        raw_name = payload.get("name") or payload.get("tool_name")
        if (
            not isinstance(raw_id, str)
            or not raw_id
            or not isinstance(raw_name, str)
            or not raw_name
        ):
            return None
        raw_arguments = payload.get("arguments", payload.get("args", {}))
        arguments_json = payload.get("arguments_json")
        if not isinstance(arguments_json, str):
            arguments_json = raw_arguments if isinstance(raw_arguments, str) else None
        if isinstance(raw_arguments, str):
            import json

            try:
                parsed = json.loads(raw_arguments)
            except json.JSONDecodeError:
                parsed = {}
        else:
            parsed = raw_arguments
        if not isinstance(parsed, dict):
            parsed = {}
        call_type = payload.get("type", payload.get("call_type", "function"))
        return cls(
            id=raw_id,
            tool_name=raw_name,
            args=parsed,
            call_type=str(call_type or "function"),
            arguments_json=arguments_json,
        )


@dataclass(frozen=True, slots=True)
class ToolResult:
    """工具执行结果，与 ToolCall.id 一一对应。

    error 为 None 表示成功，非 None 时 output 可忽略。
    """

    tool_call_id: str
    output: str
    error: str | None = None

    @property
    def is_error(self) -> bool:
        """是否为错误结果。"""
        return self.error is not None


class UsageOperation(StrEnum):
    """模型用量所属的操作，不绑定供应商接口。"""

    CHAT = "chat"
    EMBEDDING = "embedding"
    CONTEXT_COMPRESSION = "context_compression"
    RERANK = "rerank"


@dataclass(frozen=True, slots=True)
class UsageMetrics:
    """供应商无关的用量；None 表示未知，0 表示明确报告零消耗。

    缓存输入是输入 Token 的子集，总量是汇总信息，均不得再次累加计费。
    provider 标识适配来源，不推断中转服务背后的实际供应商。
    """

    provider: str
    operation: UsageOperation = UsageOperation.CHAT
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cached_input_tokens: int | None = None

    def __post_init__(self) -> None:
        for name in ("input_tokens", "output_tokens", "total_tokens", "cached_input_tokens"):
            value = getattr(self, name)
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ValueError(f"{name} 必须是非负整数或 None")

    def as_dict(self) -> dict[str, str | int | None]:
        """只暴露标准计量字段，不携带原始响应或凭据。"""
        return {
            "provider": self.provider,
            "operation": self.operation.value,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "cached_input_tokens": self.cached_input_tokens,
        }


@dataclass(frozen=True, slots=True)
class ModelResponse:
    """模型单次推理的完整响应。

    content 为文字回复（可为空字符串）；
    tool_calls 非空时表示模型请求执行工具，Loop 应先执行工具再继续推理。
    finish_reason/native_finish_reason 由模型提供，用于决定 Loop 是否终止。
    usage 为子适配器标准化后的用量；未报告时保持 None。
    """

    content: str
    tool_calls: tuple[ToolCall, ...] = field(default_factory=tuple)
    finish_reason: str = "stop"
    usage: UsageMetrics | None = None
    reasoning_content: str | None = None
    native_finish_reason: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def has_tool_calls(self) -> bool:
        """模型是否请求了工具调用。"""
        return len(self.tool_calls) > 0


@dataclass(frozen=True, slots=True)
class LoopConfig:
    """AgentLoop 的运行参数配置。

    max_steps：单次 Run 允许的最大步骤数，防止无限循环。
    max_tokens_per_step：单步推理最大 token 数，由 ModelProvider 实现时使用。
    tool_timeout_seconds：单个工具调用的超时上限（秒）。

    上下文预算按模型窗口的 token 显式声明，不按模型名猜测，也不用字符数
    近似 token：``context_window_tokens`` 是模型真实窗口，输出预留与安全
    余量从中扣除后得到输入预算。超过软阈值只允许一种压缩手段——大模型
    语义摘要；没有可退的有损降级。

    所有参数都有**商业级上限**（见下方 ``*_LIMIT`` 常量）：Session 配置由
    调用方提交，若只校验下限，一个百万步、32 万 tokens/步、整小时工具超时
    的配置就能把单租户成本放大到不可控。上限在领域层强制，任何绕过 API
    的写入路径（Console、迁移脚本、内部调用）同样受限。
    """

    max_steps: int = 20
    max_tokens_per_step: int = 4096
    tool_timeout_seconds: float = 30.0
    # Context window management
    context_window_tokens: int = 128_000
    context_output_reserve_tokens: int = 8_192
    context_safety_margin_tokens: int = 4_096
    context_compression_trigger_ratio: float = 0.8
    context_compression_target_ratio: float = 0.5
    context_recent_tokens: int | None = None
    context_summary_max_chars: int = 8_000
    context_summary_max_tokens: int = 2_048
    context_summary_input_tokens: int = 100_000
    context_compression_max_attempts: int = 3
    context_retrieval_top_k: int = 10
    context_recent_window: int = 20
    repeat_tool_call_threshold: int = 3
    # 死循环硬熔断余量：连续重复达到 threshold 时注入纠偏提示，
    # 达到 threshold + repeat_tool_call_breaker_offset 时直接熔断终止任务。
    repeat_tool_call_breaker_offset: int = 2
    # 主模型遇到限流/临时故障/超时时的多路备用模型降级链（按序回退）。
    fallback_models: tuple[str, ...] = ()
    # 工具定义注入预算：按序列化后的字节数计，不用字符数近似 token。
    # 会话可用工具的总定义体积超过预算时，只注入能吃下的部分，其余由
    # ``tools.search`` 按关键词检索后追加；未超预算时全量注入，行为不变。
    tool_injection_budget_bytes: int = 65_536
    tool_search_top_k: int = 8
    # 上下文历史分区预算；0 表示由总输入预算与其它固定部分动态计算。
    context_summary_budget_tokens: int = 0
    context_retrieval_budget_tokens: int = 0
    context_recent_window_budget_tokens: int = 0
    # Sub-Agent 治理护栏：max_spawn_depth=0 表示禁用派生；fast/strong 为分层路由目标模型名。
    max_spawn_depth: int = 2
    max_subagents_per_task: int = 8
    subagent_fast_model: str = ""
    subagent_strong_model: str = ""

    @property
    def context_input_budget_tokens(self) -> int:
        """单次请求允许携带的最大输入 token 数。"""
        return (
            self.context_window_tokens
            - self.context_output_reserve_tokens
            - self.context_safety_margin_tokens
        )

    @property
    def context_compression_trigger_tokens(self) -> int:
        """达到这个输入体积就必须先摘要，再发请求。"""
        return int(self.context_input_budget_tokens * self.context_compression_trigger_ratio)

    @property
    def context_compression_target_tokens(self) -> int:
        """摘要希望压到的目标体积；用于判断摘要是否真的有收益。"""
        return int(self.context_input_budget_tokens * self.context_compression_target_ratio)

    def __post_init__(self) -> None:
        """校验配置合法性（下限 + 商业级上限）。"""
        if self.max_steps < 1:
            raise ValueError(f"max_steps 必须 >= 1，当前值：{self.max_steps}")
        if self.max_steps > MAX_STEPS_LIMIT:
            raise ValueError(f"max_steps 不能超过 {MAX_STEPS_LIMIT}，当前值：{self.max_steps}")
        if self.max_tokens_per_step < 1:
            raise ValueError(f"max_tokens_per_step 必须 >= 1，当前值：{self.max_tokens_per_step}")
        if self.max_tokens_per_step > MAX_TOKENS_PER_STEP_LIMIT:
            raise ValueError(
                f"max_tokens_per_step 不能超过 {MAX_TOKENS_PER_STEP_LIMIT}，"
                f"当前值：{self.max_tokens_per_step}"
            )
        if self.tool_timeout_seconds <= 0:
            raise ValueError(f"tool_timeout_seconds 必须 > 0，当前值：{self.tool_timeout_seconds}")
        if self.tool_timeout_seconds > MAX_TOOL_TIMEOUT_SECONDS:
            raise ValueError(
                f"tool_timeout_seconds 不能超过 {MAX_TOOL_TIMEOUT_SECONDS} 秒，"
                f"当前值：{self.tool_timeout_seconds}"
            )
        if self.context_window_tokens < 4096:
            raise ValueError(
                f"context_window_tokens 必须 >= 4096，当前值：{self.context_window_tokens}"
            )
        if self.context_window_tokens > MAX_CONTEXT_WINDOW_TOKENS:
            raise ValueError(
                f"context_window_tokens 不能超过 {MAX_CONTEXT_WINDOW_TOKENS}，"
                f"当前值：{self.context_window_tokens}"
            )
        if self.context_output_reserve_tokens < 1:
            raise ValueError(
                "context_output_reserve_tokens 必须 >= 1，"
                f"当前值：{self.context_output_reserve_tokens}"
            )
        if self.context_output_reserve_tokens > MAX_CONTEXT_OUTPUT_RESERVE_TOKENS:
            raise ValueError(
                "context_output_reserve_tokens 不能超过 "
                f"{MAX_CONTEXT_OUTPUT_RESERVE_TOKENS}，当前值：{self.context_output_reserve_tokens}"
            )
        if self.context_output_reserve_tokens < self.max_tokens_per_step:
            raise ValueError(
                "context_output_reserve_tokens 不能小于 max_tokens_per_step："
                f"{self.context_output_reserve_tokens} < {self.max_tokens_per_step}"
            )
        if self.context_safety_margin_tokens < 0:
            raise ValueError(
                "context_safety_margin_tokens 必须 >= 0，"
                f"当前值：{self.context_safety_margin_tokens}"
            )
        if self.context_safety_margin_tokens > MAX_CONTEXT_SAFETY_MARGIN_TOKENS:
            raise ValueError(
                "context_safety_margin_tokens 不能超过 "
                f"{MAX_CONTEXT_SAFETY_MARGIN_TOKENS}，当前值：{self.context_safety_margin_tokens}"
            )
        if self.context_input_budget_tokens < 1000:
            raise ValueError(
                "窗口扣除输出预留与安全余量后的输入预算必须 >= 1000，"
                f"当前值：{self.context_input_budget_tokens}"
            )
        if not 0.0 < self.context_compression_trigger_ratio <= 1.0:
            raise ValueError(
                "context_compression_trigger_ratio 必须在 (0, 1] 范围内，"
                f"当前值：{self.context_compression_trigger_ratio}"
            )
        if not 0.0 < self.context_compression_target_ratio < self.context_compression_trigger_ratio:
            raise ValueError(
                "context_compression_target_ratio 必须在 (0, trigger_ratio) 范围内，"
                f"当前值：{self.context_compression_target_ratio}"
            )
        if self.context_recent_tokens is not None and self.context_recent_tokens < 1000:
            raise ValueError(
                "context_recent_tokens 必须 >= 1000 或为 None，"
                f"当前值：{self.context_recent_tokens}"
            )
        if self.context_summary_max_chars < 200:
            raise ValueError(
                f"context_summary_max_chars 必须 >= 200，当前值：{self.context_summary_max_chars}"
            )
        if self.context_summary_max_chars > MAX_CONTEXT_SUMMARY_CHARS:
            raise ValueError(
                "context_summary_max_chars 不能超过 "
                f"{MAX_CONTEXT_SUMMARY_CHARS}，当前值：{self.context_summary_max_chars}"
            )
        if self.context_summary_max_tokens < 128:
            raise ValueError(
                f"context_summary_max_tokens 必须 >= 128，当前值：{self.context_summary_max_tokens}"
            )
        if self.context_summary_max_tokens > MAX_CONTEXT_SUMMARY_TOKENS:
            raise ValueError(
                "context_summary_max_tokens 不能超过 "
                f"{MAX_CONTEXT_SUMMARY_TOKENS}，当前值：{self.context_summary_max_tokens}"
            )
        if self.context_summary_input_tokens < 1000:
            raise ValueError(
                "context_summary_input_tokens 必须 >= 1000，"
                f"当前值：{self.context_summary_input_tokens}"
            )
        if self.context_summary_input_tokens > MAX_CONTEXT_SUMMARY_INPUT_TOKENS:
            raise ValueError(
                "context_summary_input_tokens 不能超过 "
                f"{MAX_CONTEXT_SUMMARY_INPUT_TOKENS}，当前值：{self.context_summary_input_tokens}"
            )
        if not 1 <= self.context_compression_max_attempts <= 10:
            raise ValueError(
                "context_compression_max_attempts 必须在 1..10 范围内，"
                f"当前值：{self.context_compression_max_attempts}"
            )
        if self.context_retrieval_top_k < 1:
            raise ValueError(
                f"context_retrieval_top_k 必须 >= 1，当前值：{self.context_retrieval_top_k}"
            )
        if self.context_retrieval_top_k > MAX_CONTEXT_RETRIEVAL_TOP_K:
            raise ValueError(
                "context_retrieval_top_k 不能超过 "
                f"{MAX_CONTEXT_RETRIEVAL_TOP_K}，当前值：{self.context_retrieval_top_k}"
            )
        if self.context_recent_window < 1:
            raise ValueError(
                f"context_recent_window 必须 >= 1，当前值：{self.context_recent_window}"
            )
        if self.context_recent_window > MAX_CONTEXT_RECENT_WINDOW:
            raise ValueError(
                "context_recent_window 不能超过 "
                f"{MAX_CONTEXT_RECENT_WINDOW}，当前值：{self.context_recent_window}"
            )
        if self.repeat_tool_call_threshold < 1:
            raise ValueError(
                f"repeat_tool_call_threshold 必须 >= 1，当前值：{self.repeat_tool_call_threshold}"
            )
        if self.repeat_tool_call_threshold > MAX_REPEAT_TOOL_CALL_THRESHOLD:
            raise ValueError(
                "repeat_tool_call_threshold 不能超过 "
                f"{MAX_REPEAT_TOOL_CALL_THRESHOLD}，当前值：{self.repeat_tool_call_threshold}"
            )
        if self.tool_injection_budget_bytes < 1:
            raise ValueError(
                f"tool_injection_budget_bytes 必须 >= 1，当前值：{self.tool_injection_budget_bytes}"
            )
        if self.tool_injection_budget_bytes > MAX_TOOL_INJECTION_BUDGET_BYTES:
            raise ValueError(
                "tool_injection_budget_bytes 不能超过 "
                f"{MAX_TOOL_INJECTION_BUDGET_BYTES}，"
                f"当前值：{self.tool_injection_budget_bytes}"
            )
        if self.tool_search_top_k < 1:
            raise ValueError(f"tool_search_top_k 必须 >= 1，当前值：{self.tool_search_top_k}")
        if self.tool_search_top_k > MAX_TOOL_SEARCH_TOP_K:
            raise ValueError(
                "tool_search_top_k 不能超过 "
                f"{MAX_TOOL_SEARCH_TOP_K}，当前值：{self.tool_search_top_k}"
            )
        for name, value, maximum in (
            (
                "context_summary_budget_tokens",
                self.context_summary_budget_tokens,
                MAX_CONTEXT_SUMMARY_BUDGET_TOKENS,
            ),
            (
                "context_retrieval_budget_tokens",
                self.context_retrieval_budget_tokens,
                MAX_CONTEXT_RETRIEVAL_BUDGET_TOKENS,
            ),
            (
                "context_recent_window_budget_tokens",
                self.context_recent_window_budget_tokens,
                MAX_CONTEXT_RECENT_WINDOW_BUDGET_TOKENS,
            ),
        ):
            if value < 0 or value > maximum:
                raise ValueError(f"{name} 必须在 0..{maximum} 范围内，当前值：{value}")
        if self.max_spawn_depth < 0 or self.max_spawn_depth > MAX_SPAWN_DEPTH_LIMIT:
            raise ValueError(
                f"max_spawn_depth 必须在 0..{MAX_SPAWN_DEPTH_LIMIT} 范围内，"
                f"当前值：{self.max_spawn_depth}"
            )
        if (
            self.max_subagents_per_task < 1
            or self.max_subagents_per_task > MAX_SUBAGENTS_PER_TASK_LIMIT
        ):
            raise ValueError(
                f"max_subagents_per_task 必须在 1..{MAX_SUBAGENTS_PER_TASK_LIMIT} 范围内，"
                f"当前值：{self.max_subagents_per_task}"
            )
        for field_name, model_name in (
            ("subagent_fast_model", self.subagent_fast_model),
            ("subagent_strong_model", self.subagent_strong_model),
        ):
            if not isinstance(model_name, str) or len(model_name) > MAX_SUBAGENT_MODEL_NAME_CHARS:
                raise ValueError(
                    f"{field_name} 必须是长度不超过 {MAX_SUBAGENT_MODEL_NAME_CHARS} 的字符串"
                )
        if (
            isinstance(self.repeat_tool_call_breaker_offset, bool)
            or not 0 <= self.repeat_tool_call_breaker_offset <= MAX_REPEAT_BREAKER_OFFSET
        ):
            raise ValueError(
                f"repeat_tool_call_breaker_offset 必须在 0..{MAX_REPEAT_BREAKER_OFFSET} 范围内，"
                f"当前值：{self.repeat_tool_call_breaker_offset}"
            )
        if (
            not isinstance(self.fallback_models, tuple)
            or len(self.fallback_models) > MAX_FALLBACK_MODELS
        ):
            raise ValueError(f"fallback_models 最多支持 {MAX_FALLBACK_MODELS} 个备用模型")
        for idx, fb_model in enumerate(self.fallback_models):
            if (
                not isinstance(fb_model, str)
                or not fb_model.strip()
                or len(fb_model) > MAX_SUBAGENT_MODEL_NAME_CHARS
            ):
                raise ValueError(
                    f"fallback_models[{idx}] 必须是非空且不超过 "
                    f"{MAX_SUBAGENT_MODEL_NAME_CHARS} 字符的模型名"
                )
