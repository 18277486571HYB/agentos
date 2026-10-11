"""Agent Loop 的领域类型：消息、工具调用、工具结果与循环配置。

规则：只依赖 stdlib 和纯类型，禁止引入任何框架或基础设施依赖。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class MessageRole(StrEnum):
    """消息角色。"""

    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


@dataclass(frozen=True, slots=True)
class ModelMessage:
    """Loop 中单条消息，对应 LLM 对话历史中的一条记录。

    tool_call_id 仅在 role=TOOL 时有意义，用于关联工具调用结果。
    """

    role: MessageRole
    content: str
    tool_call_id: str | None = None


@dataclass(frozen=True, slots=True)
class ToolCall:
    """模型请求执行的工具调用。

    id 由模型生成，在单次响应中唯一；执行结果通过相同 id 关联回 ToolResult。
    args 为工具的 JSON 可序列化参数。
    """

    id: str
    tool_name: str
    args: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(cls, tool_name: str, args: dict[str, Any] | None = None) -> ToolCall:
        """生成带随机 id 的工具调用（供测试或本地 stub 使用）。"""
        return cls(
            id=str(uuid.uuid4()),
            tool_name=tool_name,
            args=args or {},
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
    finish_reason 由模型提供，用于决定 Loop 是否终止。
    usage 为子适配器标准化后的用量；未报告时保持 None。
    """

    content: str
    tool_calls: tuple[ToolCall, ...] = field(default_factory=tuple)
    finish_reason: str = "stop"
    usage: UsageMetrics | None = None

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
    """

    max_steps: int = 20
    max_tokens_per_step: int = 4096
    tool_timeout_seconds: float = 30.0
    # Context window management
    max_context_chars: int = 80_000
    compression_threshold: float = 0.8
    context_retrieval_top_k: int = 10
    context_recent_window: int = 20

    def __post_init__(self) -> None:
        """校验配置合法性。"""
        if self.max_steps < 1:
            raise ValueError(f"max_steps 必须 >= 1，当前值：{self.max_steps}")
        if self.max_tokens_per_step < 1:
            raise ValueError(f"max_tokens_per_step 必须 >= 1，当前值：{self.max_tokens_per_step}")
        if self.tool_timeout_seconds <= 0:
            raise ValueError(f"tool_timeout_seconds 必须 > 0，当前值：{self.tool_timeout_seconds}")
        if self.max_context_chars < 1000:
            raise ValueError(f"max_context_chars 必须 >= 1000，当前值：{self.max_context_chars}")
        if not 0.0 < self.compression_threshold <= 1.0:
            raise ValueError(
                f"compression_threshold 必须在 (0, 1] 范围内，当前值：{self.compression_threshold}"
            )
        if self.context_retrieval_top_k < 1:
            raise ValueError(
                f"context_retrieval_top_k 必须 >= 1，当前值：{self.context_retrieval_top_k}"
            )
        if self.context_recent_window < 1:
            raise ValueError(
                f"context_recent_window 必须 >= 1，当前值：{self.context_recent_window}"
            )
