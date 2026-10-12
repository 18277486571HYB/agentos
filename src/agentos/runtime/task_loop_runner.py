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
from collections.abc import Awaitable, Callable, Collection
from typing import TYPE_CHECKING, Any, TypeVar

from agentos.application.ports.event_index_message import EventIndexMessage
from agentos.application.ports.tool_executor import (
    ToolAuthorizationError,
    ToolExecutorError,
    ToolExecutorPort,
    ToolNotFoundError,
)
from agentos.application.usage_ledger import save_usage_metrics
from agentos.domain.errors import DeadlineExceededError, ExternalDependencyError
from agentos.domain.event import AgentEvent, EventType
from agentos.domain.loop import (
    DeltaKind,
    LoopConfig,
    ModelResponse,
    ToolCall,
    ToolResult,
)
from agentos.domain.model_history import ToolLoopDiagnostics
from agentos.domain.operation import Operation
from agentos.domain.run import AgentRun, AgentStep, RunStatus
from agentos.runtime.context import AgentContext

if TYPE_CHECKING:
    from agentos.application.context_engine import ContextEngine as AppContextEngine
    from agentos.application.ports.token_stream import StreamEvent, TokenStreamPublisher
    from agentos.domain.ports import EventStore, UnitOfWork
    from agentos.runtime.model_gateway import ModelGateway

LOGGER = logging.getLogger(__name__)

_T = TypeVar("_T")

# 单步最大 token 预算（防止单步失控）
_MAX_TOKENS_PER_STEP = 4096


class _EmptyContextRetriever:
    """没有正式检索适配器时的安全降级实现。"""

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
    ) -> list[AgentEvent]:
        return []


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


class _LoopCancelled(Exception):
    """cancel_event 在外部调用完成前触发，阻止后续持久化。"""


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
        uow_factory: Callable[[], UnitOfWork],
        model_gateway: ModelGateway,
        tool_executor: ToolExecutorPort,
        worker_id: str,
        *,
        context_recent_turns: int = 10,
        context_retrieval_top_k: int = 10,
        context_max_tokens: int = 6000,
        token_stream_publisher: TokenStreamPublisher | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._model_gateway = model_gateway
        self._tool_executor = tool_executor
        self._worker_id = worker_id
        self._context_recent_turns = context_recent_turns
        self._context_retrieval_top_k = context_retrieval_top_k
        self._context_max_tokens = context_max_tokens
        self._token_stream_publisher = token_stream_publisher
        self._context_engine_factory: Callable[[EventStore], AppContextEngine] | None = None

    def set_context_engine_factory(
        self,
        context_engine_factory: Callable[[EventStore], AppContextEngine],
    ) -> None:
        """注入正式 Application ContextEngine 工厂。"""
        self._context_engine_factory = context_engine_factory

    def set_context_adapters(
        self,
        context_engine_factory: Callable[[EventStore], AppContextEngine],
        _event_indexer: object | None = None,
    ) -> None:
        """兼容旧装配入口，但索引已由 EventIndex Outbox 负责。"""
        self.set_context_engine_factory(context_engine_factory)

    async def _stream_response(
        self,
        *,
        tenant_id: str,
        session_id: uuid.UUID,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_index: int,
        messages: list[Any],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        cancel_event: asyncio.Event,
    ) -> ModelResponse:
        """流式推理并把瞬时 delta 推送到 Redis；失败时发 delta_reset 帧。

        返回值仍是完整 ModelResponse，由调用方经 `_persist_step` 写入
        EventStore；delta 只是尽力而为的旁路，不落库、不可重放。
        """
        publisher = self._token_stream_publisher
        if publisher is None:
            return await self._await_with_cancel(
                self._model_gateway.stream_complete_response(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                ),
                cancel_event,
            )

        stream_id = uuid.uuid4().hex
        sequence = 0

        async def publish_frame(
            event: StreamEvent,
            *,
            kind: DeltaKind = "content",
            text: str = "",
            delta_sequence: int = 0,
        ) -> None:
            await publisher.publish(
                {
                    "event": event,
                    "tenant_id": tenant_id,
                    "session_id": str(session_id),
                    "task_id": str(task_id),
                    "run_id": str(run_id),
                    "step_index": step_index,
                    "stream_id": stream_id,
                    "delta_sequence": delta_sequence,
                    "kind": kind,
                    "text": text,
                }
            )

        async def on_delta(kind: DeltaKind, text: str) -> None:
            nonlocal sequence
            sequence += 1
            await publish_frame("delta", kind=kind, text=text, delta_sequence=sequence)

        await publish_frame("stream_start")
        try:
            response = await self._await_with_cancel(
                self._model_gateway.stream_complete_response(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    loop_config=loop_config,
                    timeout_seconds=120.0,
                    on_delta=on_delta,
                ),
                cancel_event,
            )
        except (DeadlineExceededError, ExternalDependencyError):
            # 让客户端丢弃半截缓冲；真正的最终答案仍由非流式回退经
            # MODEL_RESPONSE 事件交付。
            await publish_frame("delta_reset", delta_sequence=sequence)
            raise
        await publish_frame("stream_end", delta_sequence=sequence)
        return response

    async def _await_with_cancel(
        self,
        awaitable: Awaitable[_T],
        cancel_event: asyncio.Event,
    ) -> _T:
        """等待外部协程；取消信号到达时取消底层调用并停止 Loop。"""
        operation = asyncio.ensure_future(awaitable)
        cancellation = asyncio.create_task(cancel_event.wait())
        try:
            done, _ = await asyncio.wait(
                (operation, cancellation),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if cancellation in done and cancel_event.is_set():
                if not operation.done():
                    operation.cancel()
                try:
                    await operation
                except BaseException:
                    pass
                raise _LoopCancelled
            return await operation
        finally:
            if not cancellation.done():
                cancellation.cancel()
            try:
                await cancellation
            except asyncio.CancelledError:
                pass

    async def run_task(
        self,
        *,
        task_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        input_message: str,
        cancel_event: asyncio.Event,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> LoopResult:
        """执行一个完整 Task 的 Agent Loop，返回执行结果。

        ``lease_check`` 在所有业务持久化点前后校验 Worker 的 fencing token。
        它是可选的，以便保留不使用 Worker lease 的纯运行时测试入口。
        """
        if lease_check is not None:
            await lease_check()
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
            session_id=session_id,
            lease_check=lease_check,
            lease_worker_id=lease_worker_id,
            fencing_token=fencing_token,
        )

        steps_executed = 0
        final_output = ""
        finish_reason = "stop"
        error_message: str | None = None
        execution_error: BaseException | None = None
        tool_diagnostics = ToolLoopDiagnostics()
        repeat_detected = False

        try:
            # 3. 主循环：重建 Context → 推理 → 工具调用 → 持久化
            while steps_executed < loop_config.max_steps:
                if lease_check is not None:
                    await lease_check()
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
                    input_message=input_message,
                    task_id=task_id,
                )

                # 加载本次通用 Agent 配置允许的工具 schema，注入给模型
                tools = await self._load_tool_definitions(
                    tenant_id=tenant_id,
                    tool_names=list(agent_config.get("tool_names", [])),
                )

                # 首轮或 Recovery：上一轮 assistant 已声明但未落账的工具先恢复执行，
                # 避免向模型发送缺少 tool 结果的 assistant 消息。
                if ctx.pending_tool_calls:
                    await self._execute_tools(
                        run_id=run.id,
                        session_id=session_id,
                        tenant_id=tenant_id,
                        task_id=task_id,
                        step_index=steps_executed,
                        tool_calls=list(ctx.pending_tool_calls),
                        loop_config=loop_config,
                        cancel_event=cancel_event,
                        # pending_tool_calls 已由 ContextEngine 按最后一条
                        # MODEL_RESPONSE 过滤为未落账调用；这里不能再拿全局
                        # 历史 call ID 过滤，否则重复 ID 会让恢复分支无进展。
                        completed_tool_call_ids=None,
                        lease_check=lease_check,
                        lease_worker_id=lease_worker_id,
                        fencing_token=fencing_token,
                    )
                    # 工具恢复不是一次新的模型推理，不消耗 max_steps。
                    # 下一轮必须重新构建上下文，确认 assistant/tool 配对已完整。
                    continue

                # 推理
                if lease_check is not None:
                    await lease_check()
                if self._token_stream_publisher is None:
                    try:
                        response = await self._await_with_cancel(
                            self._model_gateway.complete(
                                messages=ctx.message_list,
                                tools=tools,
                                model_config=dict(agent_config["model_config"]),
                                loop_config=loop_config,
                                timeout_seconds=120.0,
                            ),
                            cancel_event,
                        )
                    except _LoopCancelled:
                        finish_reason = "cancelled"
                        break
                    except DeadlineExceededError:
                        error_message = "模型推理超时"
                        finish_reason = "error"
                        LOGGER.warning("模型推理超时", extra={"task_id": str(task_id)})
                        break
                    except ExternalDependencyError:
                        error_message = "模型服务不可用"
                        finish_reason = "error"
                        break
                else:
                    try:
                        response = await self._stream_response(
                            tenant_id=tenant_id,
                            session_id=session_id,
                            task_id=task_id,
                            run_id=run.id,
                            step_index=steps_executed,
                            messages=ctx.message_list,
                            tools=tools,
                            model_config=dict(agent_config["model_config"]),
                            loop_config=loop_config,
                            cancel_event=cancel_event,
                        )
                    except _LoopCancelled:
                        finish_reason = "cancelled"
                        break
                    except (DeadlineExceededError, ExternalDependencyError) as stream_exc:
                        LOGGER.warning(
                            "流式模型调用失败，回退到非流式调用",
                            extra={
                                "task_id": str(task_id),
                                "error_type": type(stream_exc).__name__,
                            },
                        )
                        try:
                            response = await self._await_with_cancel(
                                self._model_gateway.complete(
                                    messages=ctx.message_list,
                                    tools=tools,
                                    model_config=dict(agent_config["model_config"]),
                                    loop_config=loop_config,
                                    timeout_seconds=120.0,
                                ),
                                cancel_event,
                            )
                        except _LoopCancelled:
                            finish_reason = "cancelled"
                            break
                        except DeadlineExceededError:
                            error_message = "模型推理超时"
                            finish_reason = "error"
                            LOGGER.warning("模型推理超时", extra={"task_id": str(task_id)})
                            break
                        except ExternalDependencyError:
                            error_message = "模型服务不可用"
                            finish_reason = "error"
                            break

                steps_executed += 1

                if cancel_event.is_set():
                    finish_reason = "cancelled"
                    break
                if lease_check is not None:
                    await lease_check()

                # 写入 MODEL_RESPONSE 事件和本轮 Step
                await self._persist_step(
                    run_id=run.id,
                    session_id=session_id,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    step_index=steps_executed - 1,
                    response=response,
                    model_config=dict(agent_config["model_config"]),
                    agent_id=run.agent_id,
                    lease_check=lease_check,
                    lease_worker_id=lease_worker_id,
                    fencing_token=fencing_token,
                )

                if response.content:
                    final_output = response.content

                if response.has_tool_calls:
                    repeat_count = tool_diagnostics.observe(response)
                    if repeat_count >= loop_config.repeat_tool_call_threshold:
                        repeat_detected = True
                        LOGGER.warning(
                            "检测到重复工具调用，继续执行但记录非收敛诊断",
                            extra={
                                "task_id": str(task_id),
                                "repeat_count": repeat_count,
                                "tool_calls": [
                                    {
                                        "id": call.id,
                                        "tool_name": call.tool_name,
                                        "arguments": call.args,
                                    }
                                    for call in response.tool_calls
                                ],
                            },
                        )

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
                    # 新响应的 call 不应被更早轮次的同名 ID 抑制；
                    # 历史结果只用于 Recovery 的 pending_tool_calls 过滤。
                    completed_tool_call_ids=None,
                    loop_config=loop_config,
                    cancel_event=cancel_event,
                    lease_check=lease_check,
                    lease_worker_id=lease_worker_id,
                    fencing_token=fencing_token,
                )

            else:
                finish_reason = "max_steps"
                error_message = (
                    f"已达到最大步骤数 {loop_config.max_steps}；检测到重复工具调用，模型未收敛"
                    if repeat_detected
                    else f"已达到最大步骤数 {loop_config.max_steps}"
                )
                LOGGER.warning(
                    "AgentLoop 达到最大步骤数限制",
                    extra={"task_id": str(task_id), "max_steps": loop_config.max_steps},
                )

        except _LoopCancelled:
            finish_reason = "cancelled"
        except Exception as exc:
            execution_error = exc
            finish_reason = "error"
            error_message = "执行异常"
            LOGGER.exception(
                "TaskLoopRunner 执行异常",
                extra={"task_id": str(task_id)},
            )
            raise

        finally:
            # 更新 AgentRun 终态；租约失效时禁止写入旧 Worker 的结果。
            final_run_status = (
                RunStatus.COMPLETED
                if finish_reason == "stop"
                else RunStatus.CANCELLED
                if finish_reason == "cancelled"
                else RunStatus.FAILED
            )
            try:
                await self._finish_run(
                    run=run,
                    tenant_id=tenant_id,
                    task_id=task_id,
                    session_id=session_id,
                    status=final_run_status,
                    lease_check=lease_check,
                    lease_worker_id=lease_worker_id,
                    fencing_token=fencing_token,
                )
            except Exception:
                if execution_error is None:
                    raise
                LOGGER.warning(
                    "AgentRun 收尾写入失败，保留原始执行异常",
                    extra={"task_id": str(task_id)},
                    exc_info=True,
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
        if (
            not isinstance(model_config, dict)
            or not model_config.get("provider")
            or not model_config.get("model")
        ):
            raise ValueError("Session config.model_config 必须包含 provider 和 model")
        runtime = config.get("runtime_policy") or {}
        if not isinstance(runtime, dict):
            raise ValueError("Session config.runtime_policy 必须是对象")
        loop_config = LoopConfig(
            max_steps=int(runtime.get("max_steps", 20)),
            max_tokens_per_step=int(runtime.get("max_tokens_per_step", _MAX_TOKENS_PER_STEP)),
            tool_timeout_seconds=float(runtime.get("tool_timeout_seconds", 30.0)),
            max_context_chars=int(runtime.get("context_max_tokens", self._context_max_tokens) * 4),
            context_retrieval_top_k=int(
                runtime.get("context_retrieval_top_k", self._context_retrieval_top_k)
            ),
            context_recent_window=int(
                runtime.get("context_recent_turns", self._context_recent_turns)
            ),
            repeat_tool_call_threshold=int(runtime.get("repeat_tool_call_threshold", 3)),
        )
        return config, loop_config

    async def _lock_session_for_write(
        self,
        uow: UnitOfWork,
        *,
        session_id: uuid.UUID,
        tenant_id: str,
    ) -> None:
        """按统一顺序先锁住 Session，再允许锁定 Task lease。"""
        session = await uow.sessions.get_for_update(session_id, tenant_id)
        if session is None:
            raise RuntimeError("Task 写入时找不到 Session")

    async def _lock_current_lease(
        self,
        uow: UnitOfWork,
        *,
        task_id: uuid.UUID,
        lease_check: Callable[[], Awaitable[None]] | None,
        lease_worker_id: str | None,
        fencing_token: int | None,
    ) -> None:
        """在业务事务中锁定 fencing lease，避免检查后被接管再提交。"""
        if lease_worker_id is None or fencing_token is None:
            return
        current = await uow.lock_task_lease(
            task_id=task_id,
            worker_id=lease_worker_id,
            fencing_token=fencing_token,
        )
        if current:
            return
        if lease_check is not None:
            await lease_check()
        raise RuntimeError("Task lease fencing 校验失败，禁止继续写入")

    async def _create_run(
        self,
        *,
        tenant_id: str,
        agent_id: str,
        task_id: uuid.UUID,
        session_id: uuid.UUID,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> AgentRun:
        """创建 AgentRun 并持久化，返回 PENDING 状态的实体。"""
        run = AgentRun.create(
            tenant_id=tenant_id,
            agent_id=agent_id,
            metadata={"task_id": str(task_id)},
        )
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            if lease_check is not None:
                await lease_check()
            await u.runs.save_run(run)
            if lease_check is not None:
                await lease_check()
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
        task_id: uuid.UUID,
        input_message: str | None,
    ) -> AgentContext:
        """在有效 UoW 内使用正式 Application ContextEngine 重建上下文。

        EventStore 是上下文事实源；ContextEngine 工厂必须接收当前 UoW 的
        `u.events`，不能使用脱离事务的占位对象或 `None`。首轮和后续轮次
        都使用当前 Task 输入作为语义检索 query，但只有 PG 中不存在该用户
        事件时才由 ContextEngine 添加兼容消息。
        """
        if self._context_engine_factory is not None:
            uow = self._uow_factory()
            async with uow as u:
                engine = self._context_engine_factory(u.events)
                await engine.maybe_compress(
                    session_id=session_id,
                    tenant_id=tenant_id,
                    query=input_message or "",
                    loop_config=loop_config,
                )
                return await engine.build(
                    instructions=instructions,
                    model_config={},
                    loop_config=loop_config,
                    run_id=run_id,
                    tenant_id=tenant_id,
                    session_id=session_id,
                    query=input_message or "",
                    current_input=input_message,
                    task_id=task_id,
                )

        # 没有正式适配器时，仍使用 Application ContextEngine 从 PostgreSQL
        # 重建上下文，但显式关闭历史检索，避免重新依赖旧 Runtime 实现。
        from agentos.application.context_engine import ContextEngine as _ApplicationEngine

        uow = self._uow_factory()
        async with uow as u:
            engine = _ApplicationEngine(u.events, _EmptyContextRetriever())
            return await engine.build(
                instructions=instructions,
                model_config={},
                loop_config=loop_config,
                run_id=run_id,
                tenant_id=tenant_id,
                session_id=session_id,
                query=input_message or "",
                current_input=input_message,
                task_id=task_id,
            )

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
        agent_id: str = "generic-agent",
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> None:
        """持久化一轮推理步骤：AgentStep + MODEL_RESPONSE 事件 + UsageRecord。"""
        step = AgentStep.create(
            run_id=run_id,
            tenant_id=tenant_id,
            step_index=step_index,
        )
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            if lease_check is not None:
                await lease_check()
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
                    "native_finish_reason": response.native_finish_reason,
                    "has_tool_calls": response.has_tool_calls,
                    "tool_calls": [call.to_payload() for call in response.tool_calls],
                    "reasoning_content": response.reasoning_content,
                    "metadata": response.metadata,
                },
            )
            persisted_model_event = await u.events.append(model_event)
            await self._publish_index_message(u, persisted_model_event)

            # 记录 Provider 返回的真实 Token 用量；未提供可拆分 usage 时不伪造零值。
            usage_metrics = response.usage
            if usage_metrics is not None:
                correlation_id = f"model:{run_id}:step:{step_index}"
                saved_records = await save_usage_metrics(
                    u,
                    usage=usage_metrics,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    task_id=task_id,
                    run_id=run_id,
                    model_id=str(model_config.get("model", "unknown")),
                    correlation_id=correlation_id,
                )
                if saved_records == 0:
                    LOGGER.warning(
                        "Provider 返回了无法拆分的模型用量，跳过 UsageRecord",
                        extra={"provider": usage_metrics.provider, "run_id": str(run_id)},
                    )
            if lease_check is not None:
                await lease_check()
            await u.commit()

    async def _publish_index_message(
        self,
        uow: UnitOfWork,
        event: AgentEvent,
    ) -> None:
        """在同一事务中写入索引 Outbox，避免提交后丢失索引事件。"""
        message = EventIndexMessage.from_event(event)
        await uow.outbox.publish(
            topic="agentos.events.index",
            payload=message.to_bytes(),
            idempotency_key=message.idempotency_key,
            tenant_id=event.tenant_id,
        )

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
        cancel_event: asyncio.Event,
        completed_tool_call_ids: Collection[str] | None = None,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> None:
        """并发执行所有工具调用，每次调用前写 Operation PENDING，完成后更新终态。"""
        completed_ids = completed_tool_call_ids or set()
        skipped_ids = {call.id for call in tool_calls if call.id in completed_ids}
        if skipped_ids:
            LOGGER.warning(
                "恢复时跳过已有工具结果，避免重复副作用",
                extra={"task_id": str(task_id), "tool_call_ids": sorted(skipped_ids)},
            )
        tasks = [
            self._execute_one_tool(
                run_id=run_id,
                session_id=session_id,
                tenant_id=tenant_id,
                task_id=task_id,
                step_index=step_index,
                tool_call_index=index,
                tool_call=tc,
                timeout_seconds=loop_config.tool_timeout_seconds,
                cancel_event=cancel_event,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            for index, tc in enumerate(tool_calls)
            if tc.id not in completed_ids
        ]
        if not tasks:
            return
        await asyncio.gather(*tasks)

    async def _execute_one_tool(
        self,
        *,
        run_id: uuid.UUID,
        session_id: uuid.UUID,
        tenant_id: str,
        task_id: uuid.UUID,
        step_index: int,
        tool_call_index: int = 0,
        tool_call: ToolCall,
        timeout_seconds: float,
        cancel_event: asyncio.Event,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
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
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            if lease_check is not None:
                await lease_check()
            await u.operations.save(op)
            if lease_check is not None:
                await lease_check()
            await u.commit()

        # 执行工具（副作用已发出后更新 Operation）
        result: ToolResult | None = None
        final_op: Operation
        cancellation_requested = False
        try:
            result = await self._await_with_cancel(
                self._tool_executor.execute(
                    tool_call,
                    tenant_id=tenant_id,
                    run_id=str(run_id),
                    step_id=tool_call.id,
                    timeout_seconds=timeout_seconds,
                ),
                cancel_event,
            )
            if result.is_error:
                # Executor 已返回错误但没有确认副作用是否发生，不能错误标记 SUCCESS。
                final_op = op.mark_unknown(result_summary="tool returned an error")
                event_type = EventType.TOOL_ERROR
                event_payload = {
                    "tool_call_id": tool_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": tool_call.tool_name,
                    "error": "tool_result_error",
                    "operation_id": operation_id,
                }
            else:
                final_op = op.mark_success(result_summary=result.output[:256])
                event_type = EventType.TOOL_RESULT
                event_payload = {
                    "tool_call_id": tool_call.id,
                    "tool_call_index": tool_call_index,
                    "tool_name": tool_call.tool_name,
                    "output": result.output,
                    "operation_id": operation_id,
                }
        except _LoopCancelled:
            # 取消底层调用后，副作用结果仍可能未知，先写 UNKNOWN 再停止 Loop。
            cancellation_requested = True
            final_op = op.mark_unknown(result_summary="tool execution cancelled")
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": tool_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": tool_call.tool_name,
                "error": "tool_cancelled",
                "operation_id": operation_id,
            }
        except (ToolNotFoundError, ToolAuthorizationError) as exc:
            # 工具不存在或权限不足可确定未发出副作用，记录 FAILED。
            final_op = op.mark_failed(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": tool_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": tool_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
        except ToolExecutorError as exc:
            # 超时、连接错误及其他执行器错误无法证明副作用结果，记录 UNKNOWN。
            final_op = op.mark_unknown(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": tool_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": tool_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
            LOGGER.warning(
                "工具调用异常，Operation 标记为 UNKNOWN",
                extra={
                    "tool_name": tool_call.tool_name,
                    "operation_id": operation_id,
                    "error_type": type(exc).__name__,
                },
            )
        except Exception as exc:
            # 未知异常同样不能假设副作用未发生。
            final_op = op.mark_unknown(result_summary=type(exc).__name__)
            event_type = EventType.TOOL_ERROR
            event_payload = {
                "tool_call_id": tool_call.id,
                "tool_call_index": tool_call_index,
                "tool_name": tool_call.tool_name,
                "error": type(exc).__name__,
                "operation_id": operation_id,
            }
            LOGGER.warning(
                "工具调用异常，Operation 标记为 UNKNOWN",
                extra={
                    "tool_name": tool_call.tool_name,
                    "operation_id": operation_id,
                    "error_type": type(exc).__name__,
                },
            )

        if lease_check is not None:
            await lease_check()

        # 更新 Operation 终态 + 写入 TOOL_RESULT / TOOL_ERROR 事件
        uow2 = self._uow_factory()
        async with uow2 as u2:
            await self._lock_session_for_write(
                u2,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u2,
                task_id=task_id,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            if lease_check is not None:
                await lease_check()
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
            persisted_tool_event = await u2.events.append(tool_event)
            await self._publish_index_message(u2, persisted_tool_event)
            if lease_check is not None:
                await lease_check()
            await u2.commit()

        if cancellation_requested:
            raise _LoopCancelled

    async def _finish_run(
        self,
        *,
        run: AgentRun,
        tenant_id: str,
        task_id: uuid.UUID,
        session_id: uuid.UUID,
        status: RunStatus,
        lease_check: Callable[[], Awaitable[None]] | None = None,
        lease_worker_id: str | None = None,
        fencing_token: int | None = None,
    ) -> None:
        """将 AgentRun 迁移到终态。"""
        uow = self._uow_factory()
        async with uow as u:
            await self._lock_session_for_write(
                u,
                session_id=session_id,
                tenant_id=tenant_id,
            )
            await self._lock_current_lease(
                u,
                task_id=task_id,
                lease_check=lease_check,
                lease_worker_id=lease_worker_id,
                fencing_token=fencing_token,
            )
            if lease_check is not None:
                await lease_check()
            updated = run.with_status(status)
            await u.runs.save_run(updated)
            if lease_check is not None:
                await lease_check()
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

        return definitions
