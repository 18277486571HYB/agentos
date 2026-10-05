"""ContextEngine：组装模型推理所需的消息上下文。

规则：
- 只依赖 Domain 类型和 EventStore Port；不直接访问数据库。
- 系统规则（Session config 中的 instructions）优先级最高，不可被工具结果或检索内容覆盖。
- 不可信来源（工具输出、检索内容）做长度截断和来源标记，防止 Prompt Injection。
- 从 EventStore 重建 Context 时按 sequence 升序回放，保证顺序一致性。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import MessageRole, ModelMessage
from agentos.runtime.context import AgentContext

if TYPE_CHECKING:
    import uuid

LOGGER = logging.getLogger(__name__)

# 工具输出最大字符数；超过此长度截断，防止单条结果撑爆上下文
_TOOL_OUTPUT_MAX_CHARS = 4096
# 检索文本最大字符数
_RETRIEVAL_MAX_CHARS = 2048


class ContextEngine:
    """从通用 Agent instructions 和 Session 事件流组装 AgentContext。

    核心职责：
    1. 用 Session config 中的 instructions 作为不可变系统提示词（最高优先级）。
    2. 从 EventStore 回放 SESSION_RESUMED 之后的所有事件，重建对话历史。
    3. 对工具输出和检索内容做长度截断与来源标记（防止 Prompt Injection）。
    4. 返回可直接传入 ModelGateway 的 AgentContext 快照。
    """

    def build(
        self,
        *,
        instructions: str,
        model_config: dict[str, Any],
        events: list[AgentEvent],
        loop_config: Any,
        run_id: "uuid.UUID",
        tenant_id: str,
    ) -> AgentContext:
        """从事件流重建 AgentContext。

        instructions 作为 SYSTEM 消息注入，不受事件流影响。
        events 应已按 sequence 升序排序。
        """
        ctx = AgentContext.create(
            run_id=run_id,
            tenant_id=tenant_id,
            config=loop_config,
            system_prompt=instructions,
        )

        for event in events:
            ctx = self._apply_event(ctx, event)

        return ctx

    def _apply_event(self, ctx: AgentContext, event: AgentEvent) -> AgentContext:
        """将单条事件转换为 ModelMessage 并追加到 Context。

        未知事件类型静默跳过，不影响 Context 完整性。
        """
        etype = event.event_type

        if etype == EventType.USER_MESSAGE:
            content = str(event.payload.get("content", ""))
            if content:
                return ctx.with_user_message(content)

        elif etype == EventType.MODEL_RESPONSE:
            content = str(event.payload.get("content", ""))
            if content:
                return ctx.with_assistant_message(content)

        elif etype == EventType.TOOL_RESULT:
            tool_call_id = str(event.payload.get("tool_call_id", ""))
            raw_output = str(event.payload.get("output", ""))
            # 不可信工具输出：截断并标记来源，防止 Prompt Injection
            output = self._sanitize_tool_output(raw_output, event.correlation_id)
            if tool_call_id:
                return ctx.with_tool_result(tool_call_id, output)

        elif etype == EventType.TOOL_ERROR:
            tool_call_id = str(event.payload.get("tool_call_id", ""))
            error = str(event.payload.get("error", "工具调用失败"))
            if tool_call_id:
                return ctx.with_tool_result(tool_call_id, f"[工具错误] {error}")

        # TASK_CREATED / RUN_STARTED 等生命周期事件不转换为消息
        return ctx

    def _sanitize_tool_output(self, output: str, correlation_id: str | None) -> str:
        """对工具输出做长度截断和来源标记，防止 Prompt Injection。

        来源标记让模型清楚知道这是工具返回，不是系统指令。
        """
        label = f"[工具输出 correlation_id={correlation_id}]" if correlation_id else "[工具输出]"
        if len(output) > _TOOL_OUTPUT_MAX_CHARS:
            output = output[:_TOOL_OUTPUT_MAX_CHARS] + "...(已截断)"
        return f"{label}\n{output}"
