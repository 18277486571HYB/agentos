"""AgentContext：单次 Run 的运行时上下文，管理消息历史与步骤游标。

规则：
- 只依赖 Domain 类型，禁止引入任何框架或基础设施依赖。
- 消息历史和步骤列表都是追加式，不可变条目。
- 所有写方法返回更新后的新 AgentContext（函数式风格），避免共享可变状态。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field

from agentos.domain.loop import LoopConfig, ModelMessage, MessageRole


@dataclass(frozen=True, slots=True)
class AgentContext:
    """单次 AgentRun 的运行时状态快照。

    messages：模型对话历史，按追加顺序排列。
    next_step_index：下一个要创建的步骤序号，从 0 递增。
    run_id：所属运行的 UUID，贯穿整个 Loop 生命周期。
    tenant_id：所属租户，用于所有资源鉴权。
    config：Loop 运行参数。
    """

    run_id: uuid.UUID
    tenant_id: str
    config: LoopConfig
    messages: tuple[ModelMessage, ...] = field(default_factory=tuple)
    next_step_index: int = 0

    @classmethod
    def create(
        cls,
        *,
        run_id: uuid.UUID,
        tenant_id: str,
        config: LoopConfig | None = None,
        system_prompt: str | None = None,
    ) -> AgentContext:
        """工厂方法：创建初始上下文，可选注入系统提示词。"""
        initial_messages: tuple[ModelMessage, ...] = ()
        if system_prompt:
            initial_messages = (
                ModelMessage(role=MessageRole.SYSTEM, content=system_prompt),
            )
        return cls(
            run_id=run_id,
            tenant_id=tenant_id,
            config=config or LoopConfig(),
            messages=initial_messages,
            next_step_index=0,
        )

    def with_user_message(self, content: str) -> AgentContext:
        """追加用户消息，返回新上下文。"""
        return AgentContext(
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            config=self.config,
            messages=self.messages + (ModelMessage(role=MessageRole.USER, content=content),),
            next_step_index=self.next_step_index,
        )

    def with_assistant_message(self, content: str) -> AgentContext:
        """追加助手消息，返回新上下文。"""
        return AgentContext(
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            config=self.config,
            messages=self.messages
            + (ModelMessage(role=MessageRole.ASSISTANT, content=content),),
            next_step_index=self.next_step_index,
        )

    def with_tool_result(self, tool_call_id: str, output: str) -> AgentContext:
        """追加工具调用结果消息，返回新上下文。"""
        return AgentContext(
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            config=self.config,
            messages=self.messages
            + (
                ModelMessage(
                    role=MessageRole.TOOL,
                    content=output,
                    tool_call_id=tool_call_id,
                ),
            ),
            next_step_index=self.next_step_index,
        )

    def advance_step(self) -> AgentContext:
        """步骤游标 +1，返回新上下文；在创建新 AgentStep 后调用。"""
        return AgentContext(
            run_id=self.run_id,
            tenant_id=self.tenant_id,
            config=self.config,
            messages=self.messages,
            next_step_index=self.next_step_index + 1,
        )

    @property
    def step_limit_reached(self) -> bool:
        """是否已达到最大步骤数限制。"""
        return self.next_step_index >= self.config.max_steps

    @property
    def message_list(self) -> list[ModelMessage]:
        """返回可变副本的消息列表，供 ModelProvider 调用时使用。"""
        return list(self.messages)
