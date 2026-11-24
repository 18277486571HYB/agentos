"""AgentLoop：驱动单次 AgentRun 完成完整推理-工具-推理循环。

规则：
- 只依赖 Domain 类型、Application Ports 和 Runtime Context；
  禁止直接持有 Repository、SQL 连接或 HTTP 客户端。
- Loop 本身无状态，所有状态通过 AgentContext 和返回值传递。
- 工具调用失败时记录错误结果并继续 Loop，由 Loop 策略决定是否终止。
- 达到 max_steps 时以 FAILED 终止，防止无限循环。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

RequestT = TypeVar("RequestT")
ResultT = TypeVar("ResultT")

from agentos.application.ports.model_provider import ModelProviderError, ModelProviderPort
from agentos.application.ports.tool_executor import (
    ToolExecutorError,
    ToolExecutorPort,
)
from agentos.domain.loop import LoopConfig, ModelResponse, ToolResult
from agentos.domain.model_history import ToolLoopDiagnostics
from agentos.runtime.context import AgentContext

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class InMemoryLoopResult:
    """纯内存 Agent Loop 的执行结果。

    final_output：最终助手回复内容（Loop 正常完成时）。
    steps_executed：实际执行的步骤数量。
    finish_reason：Loop 终止原因（stop / max_steps / error）。
    error_message：终止原因为 error 时的脱敏错误描述。
    final_context：终止时的上下文快照，用于审计和 Checkpoint 恢复。
    """

    final_output: str
    steps_executed: int
    finish_reason: str  # "stop" | "max_steps" | "error"
    error_message: str | None
    final_context: AgentContext


class AgentLoop(ABC, Generic[RequestT, ResultT]):
    """Agent Loop 的顶级执行契约。"""

    @abstractmethod
    async def run(self, request: RequestT) -> ResultT:
        """执行一次 Agent 生命周期并返回结果。"""
        raise NotImplementedError


class InMemoryAgentLoop(AgentLoop[AgentContext, InMemoryLoopResult]):
    """在内存上下文中执行模型-工具循环，不负责持久化。"""

    def __init__(
        self,
        model_provider: ModelProviderPort,
        tool_executor: ToolExecutorPort,
    ) -> None:
        self._model = model_provider
        self._tools = tool_executor

    async def run(self, context: AgentContext) -> InMemoryLoopResult:
        """执行完整 Loop，直到模型返回 stop、达到 max_steps 或发生不可恢复错误。"""
        ctx = context
        steps_executed = 0
        final_output = ""
        diagnostics = ToolLoopDiagnostics()
        repeat_detected = False

        LOGGER.info(
            "AgentLoop 开始",
            extra={
                "run_id": str(ctx.run_id),
                "tenant_id": ctx.tenant_id,
                "max_steps": ctx.config.max_steps,
            },
        )

        while not ctx.step_limit_reached:
            steps_executed += 1

            # ── 1. 模型推理 ──────────────────────────────────────────────────
            try:
                response: ModelResponse = await self._model.complete(
                    ctx.message_list,
                    ctx.config,
                )
            except ModelProviderError as exc:
                # 模型侧错误视为不可恢复，立即以 FAILED 终止
                LOGGER.warning(
                    "模型推理失败，Loop 终止",
                    extra={"run_id": str(ctx.run_id), "error": str(exc)},
                )
                return InMemoryLoopResult(
                    final_output=final_output,
                    steps_executed=steps_executed,
                    finish_reason="error",
                    error_message=f"模型推理失败：{exc}",
                    final_context=ctx,
                )

            # 记录助手回复到上下文；空 content 的 tool call 也必须保留。
            ctx = ctx.with_assistant_response(response)
            if response.content:
                final_output = response.content

            # ── 2. 判断是否终止 ───────────────────────────────────────────────
            if not response.has_tool_calls:
                LOGGER.info(
                    "模型返回 stop，Loop 正常结束",
                    extra={
                        "run_id": str(ctx.run_id),
                        "steps": steps_executed,
                        "finish_reason": response.finish_reason,
                    },
                )
                ctx = ctx.advance_step()
                return InMemoryLoopResult(
                    final_output=final_output,
                    steps_executed=steps_executed,
                    finish_reason="stop",
                    error_message=None,
                    final_context=ctx,
                )

            # ── 3. 并发执行工具调用 ──────────────────────────────────────────
            repeat_count = diagnostics.observe(response)
            if repeat_count >= ctx.config.repeat_tool_call_threshold:
                repeat_detected = True
                LOGGER.warning(
                    "AgentLoop 检测到重复工具调用",
                    extra={"run_id": str(ctx.run_id), "repeat_count": repeat_count},
                )
            tool_results = await self._execute_tools(
                response=response,
                run_id=ctx.run_id,
                tenant_id=ctx.tenant_id,
                config=ctx.config,
            )

            # 将工具结果追加到上下文；失败信息也必须传回模型，便于模型给出恢复性回答。
            for result in tool_results:
                output = (
                    result.output
                    if not result.is_error
                    else f"[error] {result.error or 'tool execution failed'}"
                )
                ctx = ctx.with_tool_result(result.tool_call_id, output)

            ctx = ctx.advance_step()

        # ── 4. 达到最大步骤数，以 FAILED 终止 ──────────────────────────────
        LOGGER.warning(
            "AgentLoop 达到最大步骤数限制，强制终止",
            extra={
                "run_id": str(ctx.run_id),
                "max_steps": ctx.config.max_steps,
                "steps_executed": steps_executed,
            },
        )
        return InMemoryLoopResult(
            final_output=final_output,
            steps_executed=steps_executed,
            finish_reason="max_steps",
            error_message=(
                f"已达到最大步骤数限制 {ctx.config.max_steps}；模型重复请求工具未收敛"
                if repeat_detected
                else f"已达到最大步骤数限制 {ctx.config.max_steps}"
            ),
            final_context=ctx,
        )

    async def _execute_tools(
        self,
        response: ModelResponse,
        run_id: uuid.UUID,
        tenant_id: str,
        config: LoopConfig,
    ) -> list[ToolResult]:
        """并发执行所有工具调用，单个工具失败时记录错误结果并继续其他调用。"""

        async def _one(
            tool_call_id: str,
            tool_name: str,
            call_args: dict[str, Any],
        ) -> ToolResult:
            from agentos.domain.loop import ToolCall

            call = ToolCall(id=tool_call_id, tool_name=tool_name, args=call_args)
            try:
                return await self._tools.execute(
                    call,
                    tenant_id=tenant_id,
                    run_id=str(run_id),
                    step_id=tool_call_id,
                    timeout_seconds=config.tool_timeout_seconds,
                )
            except ToolExecutorError as exc:
                LOGGER.warning(
                    "工具调用失败，记录错误结果并继续",
                    extra={
                        "tool_name": tool_name,
                        "tool_call_id": tool_call_id,
                        "error": str(exc),
                    },
                )
                return ToolResult(
                    tool_call_id=tool_call_id,
                    output="",
                    error=str(exc),
                )

        tasks = [_one(tc.id, tc.tool_name, tc.args) for tc in response.tool_calls]
        return list(await asyncio.gather(*tasks))
