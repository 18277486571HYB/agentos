"""TaskLoopRunner：将 Worker Handler、ContextEngine、ModelGateway 和 AgentLoop 串联的执行单元。

规则：
- 只依赖 Application Ports、Runtime 层组件和 Domain 类型；不直接访问数据库。
- 每一步推理前校验 cancel_event；收到取消信号时立即停止，不再发起新的模型调用。
- 工具调用前写入 Operation PENDING；调用后更新 Operation 终态（SUCCESS / FAILED / UNKNOWN）。
- 每轮步骤完成后写入 STEP_COMPLETED / STEP_FAILED 事件和 Usage 记录，保证可观测性。
- 步骤七暂不实现 memory 读写（步骤七 7.3 子步骤），预留 Port 接口。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from agentos.application.ports.tool_executor import ToolExecutorPort
from agentos.application.ports.event_indexer import EventIndexerPort
from agentos.domain.errors import DeadlineExceededError, ExternalDependencyError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import LoopConfig, MessageRole, ModelMessage, ModelResponse, ToolCall, ToolResult
from agentos.domain.operation import Operation, OperationStatus
from agentos.domain.run import AgentRun, AgentStep, RunStatus, StepStatus
from agentos.domain.usage import UsageCategory, UsageRecord
from agentos.runtime.context import AgentContext

if TYPE_CHECKING:
    from agentos.application.context_engine import ContextEngine as AppContextEngine
    from agentos.domain.ports import UnitOfWork
    from agentos.runtime.model_gateway import ModelGateway

LOGGER = logging.getLogger(__name__)

# 单步最大 token 预算（防止单步失控）
_MAX_TOKENS_PER_STEP = 4096


def _fire_index(indexer: "EventIndexerPort", event: AgentEvent) -> None:
    """Schedule a fire-and-forget ES index call; never blocks the main loop."""
    async def _do() -> None:
        try:
            await indexer.index(event)
        except Exception as exc:
            LOGGER.warning("ES index failed, event_id=%s: %s", event.id, exc)
    asyncio.ensure_future(_do())


class LoopResult:
    """Task 执行结果。"""

    def __init__(
        self,
        *,
        final_output: str,
        steps_executed: int,
        finish_reason: str,
        error_message: str | None = None,
    ) -> None:
        self.final_output = final_output
        self.steps_executed = steps_executed
        self.finish_reason = finish_reason
        self.error_message = error_message


class TaskLoopRunner:
    """把 AgentLoop 执行逻辑与 UnitOfWork 持久化串联起来的 Runner。

    执行流程（每轮）：
    1. 从 EventStore 重建 AgentContext（Context Engine）
    2. 创建 AgentRun / AgentStep 并写入 DB
    3. 调用 ModelGateway 推理
    4. 若有工具调用：写 Operation PENDING → 执行工具 → 更新 Operation 终态
    5. 写入 STEP_COMPLETED / MODEL_RESPONSE / TOOL_RESULT 事件
    6. 写入 UsageRecord
    7. 检查 cancel_event，决定是否继续下一轮
    """

    def __init__(
        self,
        uow_factory: Callable[[], "UnitOfWork"],
        model_gateway: "ModelGateway",
        tool_executor: ToolExecutorPort,
        worker_id: str,
    ) -> None:
        self._uow_factory = uow_factory
        self._model_gateway = model_gateway
        self._tool_executor = tool_executor
        self._worker_id = worker_id
        self._context_engine_factory: Callable[["EventStore"], "AppContextEngine"] | None = None
        self._event_indexer: EventIndexerPort | None = None

    def set_context_adapters(
        self,
        context_engine_factory: Callable[["EventStore"], "AppContextEngine"],
        event_indexer: EventIndexerPort,
    ) -> None:
        """Inject the production context engine factory and event indexer after construction.

        Called by runner.py after the ES/gRPC adapters are built.  Keeping these
        out of __init__ lets TaskHandler construct the runner before adapters are ready
        without requiring Optional args on every call site.
        """
        self._context_engine_factory = context_engine_factory
        self._event_indexer = event_indexer

    async def run_task(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        input_message: str,
        cancel_event: asyncio.Event,
    ) -> LoopResult:
        """执行一个完整 Task 的 Agent Loop，返回执行结果。"""
        LOGGER.info(
            "TaskLoopRunner 开始执行 Task",
            extra={"task_id": str(task_id), "tenant_id": tenant_id},
        )

        # 1. 加载 Session 中保存的通用 Agent 配置
        agent_config, loop_config = await self._load_agent_config(
            session_id=session_id, tenant_id=tenant_id
        )

        # 2. 创建 AgentRun
        run = await self._create_run(
            tenant_id=tenant_id,
            agent_id="generic-agent",
            task_id=task_id,
        )

        steps_executed = 0
        final_output = ""
        finish_reason = "stop"
        error_message: str | None = None

        try:
            # 3. 主循环：重建 Context → 推理 → 工具调用 → 持久化
            while steps_executed < loop_config.max_steps:
                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break

                # 从 EventStore 重建上下文
                ctx = await self._rebuild_context(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    instructions=str(agent_config.get("instructions", "")),
                    loop_config=loop_config,
                    input_message=input_message if steps_executed == 0 else None,
                )

                # 加载本次通用 Agent 配置允许的工具 schema，注入给模型
                tools = await self._load_tool_definitions(
                    tenant_id=tenant_id,
                    tool_names=list(agent_config.get("tool_names", [])),
                )

                # 推理
                try:
                    response = await self._model_gateway.complete(
                        messages=ctx.message_list,
                        tools=tools,
                        model_config=dict(agent_config["model_config"]),
                        loop_config=loop_config,
                        timeout_seconds=120.0,
                    )
                except DeadlineExceededError as exc:
                    error_message = "模型推理超时"
                    finish_reason = "error"
                    LOGGER.warning("模型推理超时", extra={"task_id": str(task_id)})
                    break
                except ExternalDependencyError as exc:
                    error_message = "模型服务不可用"
                    finish_reason = "error"
                    break

                steps_executed += 1

                # 写入 MODEL_RESPONSE 事件和本轮 Step
                await self._persist_step(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    step_index=steps_executed - 1,
                    response=response,
                    model_config=dict(agent_config["model_config"]),
                )

                if response.content:
                    final_output = response.content

                # 判断是否终止
                if not response.has_tool_calls:
                    finish_reason = "stop"
                    break

                # 执行工具调用
                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break

                await self._execute_tools(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    step_index=steps_executed - 1,
                    tool_calls=list(response.tool_calls),
                    loop_config=loop_config,
                )

            else:
                finish_reason = "max_steps"
                error_message = f"已达到最大步骤数 {loop_config.max_steps}"
                LOGGER.warning(
                    "AgentLoop 达到最大步骤数限制",
                    extra={"task_id": str(task_id), "max_steps": loop_config.max_steps},
                )

        except Exception:
            finish_reason = "error"
            error_message = "执行异常"
            LOGGER.exception(
                "TaskLoopRunner 执行异常",
                extra={"task_id": str(task_id)},
            )
            raise

        finally:
            # 更新 AgentRun 终态
            final_run_status = (
                RunStatus.COMPLETED if finish_reason == "stop" else RunStatus.FAILED
            )
            await self._finish_run(
                run=run,
                tenant_id=tenant_id,
                status=final_run_status,
            )

        LOGGER.info(
            "TaskLoopRunner 执行完毕",
            extra={
                "task_id": str(task_id),
                "finish_reason": finish_reason,
                "steps_executed": steps_executed,
            },
        )
        return LoopResult(
            final_output=final_output,
            steps_executed=steps_executed,
            finish_reason=finish_reason,
            error_message=error_message,
        )

    async def _load_agent_config(
        self,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> tuple[dict[str, Any], LoopConfig]:
        """加载 Session 保存的通用 Agent 配置和运行限制。"""
        uow = self._uow_factory()
        async with uow as u:
            session = await u.sessions.get(session_id, tenant_id)
            if session is None:
                raise ValueError(f"Session {session_id} 不存在")
            config = dict(session.config)
        model_config = config.get("model_config")
        if not isinstance(model_config, dict) or not model_config.get("provider") or not model_config.get("model"):
            raise ValueError("Session config.model_config 必须包含 provider 和 model")
        runtime = config.get("runtime_policy") or {}
        if not isinstance(runtime, dict):
            raise ValueError("Session config.runtime_policy 必须是对象")
        loop_config = LoopConfig(
            max_steps=int(runtime.get("max_steps", 20)),
            max_tokens_per_step=int(
                runtime.get("max_tokens_per_step", _MAX_TOKENS_PER_STEP)
            ),
            tool_timeout_seconds=float(
                runtime.get("tool_timeout_seconds", 30.0)
            ),
        )
        return config, loop_config

    async def _create_run(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        task_id: uuid.UUID,
    ) -> AgentRun:
        """创建 AgentRun 并持久化，返回 PENDING 状态的实体。"""
        run = AgentRun.create(
            tenant_id=tenant_id,
            agent_id=agent_id,
            metadata={"task_id": str(task_id)},
        )
        uow = self._uow_factory()
        async with uow as u:
            await u.runs.save_run(run)
            await u.commit()
        return run

    async def _rebuild_context(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        instructions: str,
        loop_config: LoopConfig,
        input_message: str | None,
    ) -> AgentContext:
        """从 EventStore 重建 AgentContext；首轮追加用户输入消息。

        When a context_engine_factory is injected (production), we go through the
        full application.ContextEngine path: ES hybrid retrieval + compression check.
        Without it (test / stub path), we fall back to the runtime ContextEngine which
        just replays events linearly.
        """
        if self._context_engine_factory is not None:
            # Production path: MemoryContextEngine with ES retrieval + sliding window compression.
            uow = self._uow_factory()
            async with uow as u:
                events = await u.events.load_session_events(session_id, tenant_id)
            engine = self._context_engine_factory(None)
            ctx = await engine.build(
                instructions=instructions,
                model_config={},
                events=events,
                loop_config=loop_config,
                run_id=run_id,
                tenant_id=tenant_id,
                current_input=input_message,
                session_id=session_id,
            )
        else:
            # Fallback path (local/test): linear event replay via runtime ContextEngine.
            from agentos.runtime.context_engine import ContextEngine as _RuntimeEngine
            uow = self._uow_factory()
            async with uow as u:
                events = await u.events.load_session_events(session_id, tenant_id)
            _engine = _RuntimeEngine()
            ctx = _engine.build(
                instructions=instructions,
                model_config={},
                events=events,
                loop_config=loop_config,
                run_id=run_id,
                tenant_id=tenant_id,
            )

        # New Tasks persist USER_MESSAGE before they are published to the
        # worker.  Keep this fallback for tasks created before that event was
        # introduced (and for direct runner tests), but avoid duplicating the
        # current turn when it is already present in the rebuilt context.
        if input_message and (
            not ctx.message_list
            or ctx.message_list[-1].role != MessageRole.USER
            or ctx.message_list[-1].content != input_message
        ):
            ctx = ctx.with_user_message(input_message)

        return ctx

    async def _persist_step(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        step_index: int,
        response: ModelResponse,
        model_config: dict[str, Any],
    ) -> None:
        """持久化一轮推理步骤：AgentStep + MODEL_RESPONSE 事件 + UsageRecord。"""
        step = AgentStep.create(
            run_id=run_id,
            tenant_id=tenant_id,
            step_index=step_index,
        )
        uow = self._uow_factory()
        async with uow as u:
            await u.runs.save_step(step)

            # MODEL_RESPONSE 事件
            model_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=EventType.MODEL_RESPONSE,
                task_id=task_id,
                step_index=step_index,
                payload={
                    "content": response.content,
                    "finish_reason": response.finish_reason,
                    "has_tool_calls": response.has_tool_calls,
                },
            )
            await u.events.append(model_event)

            # 写 UsageRecord（token 用量由 Provider Adapter 返回，此处用占位值）
            # 真实 token 数在步骤七 Provider Adapter 集成后从 response.usage 读取
            usage = UsageRecord.create(
                tenant_id=tenant_id,
                agent_id=str(model_config.get("model", "unknown")),
                category=UsageCategory.LLM_OUTPUT_TOKENS,
                quantity=0,  # Provider Adapter 集成后替换为真实值
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                model_id=str(model_config.get("model", "unknown")),
            )
            await u.usage.save(usage)
            await u.commit()

        if self._event_indexer is not None:
            _fire_index(self._event_indexer, model_event)

    async def _execute_tools(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        step_index: int,
        tool_calls: list[ToolCall],
        loop_config: LoopConfig,
    ) -> None:
        """并发执行所有工具调用，每次调用前写 Operation PENDING，完成后更新终态。"""
        tasks = [
            self._execute_one_tool(
                run_id=run_id,
                session_id=session_id,
                tenant_id=tenant_id,
                task_id=task_id,
                step_index=step_index,
                tool_call=tc,
                timeout_seconds=loop_config.tool_timeout_seconds,
            )
            for tc in tool_calls
        ]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _execute_one_tool(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        step_index: int,
        tool_call: ToolCall,
        timeout_seconds: float,
    ) -> None:
        """执行单个工具调用并持久化 Operation 和 TOOL_RESULT 事件。"""
        operation_id = str(uuid.uuid4())

        # 写 Operation PENDING（外部副作用意图记录）
        op = Operation.create(
            operation_id=operation_id,
            tenant_id=tenant_id,
            category=f"tool_call.{tool_call.tool_name}",
            intent=f"执行工具 {tool_call.tool_name}（step_index={step_index}）",
            metadata={"tool_call_id": tool_call.id, "tool_name": tool_call.tool_name},
        )
        uow = self._uow_factory()
        async with uow as u:
            await u.operations.save(op)
            await u.commit()

        # 执行工具（副作用已发出后更新 Operation）
        result: ToolResult
        final_op: Operation
        try:
            result = await self._tool_executor.execute(
                tool_call,
                tenant_id=tenant_id,
                run_id=str(run_id),
                step_id=tool_call.id,
                timeout_seconds=timeout_seconds,
            )
            final_op = op.mark_success(result_summary=result.output[:256])
            event_type = EventType.TOOL_RESULT
            event_payload: dict[str, Any] = {
                "tool_call_id": tool_call.id,
                "tool_name": tool_call.tool_name,
                "output": result.output,
                "operation_id": operation_id,
            }
        except Exception as exc:
            # 副作用结果未知（超时/崩溃），标记 UNKNOWN，禁止重试
            final_op = op.mark_unknown(result_summary=str(exc)[:256])
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": tool_call.id,
                "tool_name": tool_call.tool_name,
                "error": str(exc),
                "operation_id": operation_id,
            }
            LOGGER.warning(
                "工具调用异常，Operation 标记为 UNKNOWN",
                extra={
                    "tool_name": tool_call.tool_name,
                    "operation_id": operation_id,
                },
            )

        # 更新 Operation 终态 + 写入 TOOL_RESULT / TOOL_ERROR 事件
        uow2 = self._uow_factory()
        async with uow2 as u2:
            await u2.operations.save(final_op)
            tool_event = AgentEvent.create(
                tenant_id=tenant_id,
                session_id=session_id,
                event_type=event_type,
                task_id=task_id,
                step_index=step_index,
                correlation_id=tool_call.id,
                payload=event_payload,
            )
            await u2.events.append(tool_event)
            await u2.commit()

        if self._event_indexer is not None:
            _fire_index(self._event_indexer, tool_event)

    async def _finish_run(
        self,
        *,
        run: AgentRun,
        tenant_id: str,
        status: RunStatus,
    ) -> None:
        """将 AgentRun 迁移到终态。"""
        uow = self._uow_factory()
        async with uow as u:
            updated = run.with_status(status)
            await u.runs.save_run(updated)
            await u.commit()

    async def _load_tool_definitions(
        self,
        *,
        tenant_id: str,
        tool_names: list[str],
    ) -> list[Any]:
        """从工具注册表加载通用 Agent 配置允许的工具 schema，返回 ToolDefinition 列表。

        工具不存在或非 ACTIVE 状态时跳过（不抛错），避免单个工具问题中断整个推理。
        """
        from agentos.runtime.model_gateway import ToolDefinition

        if not tool_names:
            return []

        uow = self._uow_factory()
        async with uow as u:
            tools = await u.tools.list_by_names(tool_names, tenant_id)

        definitions = [
            ToolDefinition(
                name=t.name,
                description=t.description,
                input_schema=t.schema.input_schema,
            )
            for t in tools
            if t.is_callable
        ]

        if len(definitions) < len(tool_names):
            missing = set(tool_names) - {d.name for d in definitions}
            LOGGER.warning(
                "部分工具不存在或不可调用，跳过注入",
                extra={"missing_tools": list(missing), "tenant_id": tenant_id},
            )

        return definitions  # type: ignore[return-value]
