"""Inline / Thread Execution Backend：复用既有 ToolExecutor 的底层适配。

Inline：直接调用注入的 EndpointToolExecutor（InProcess/MCP 分派已在其内部
完成），适用于短工具——Execution Worker 领取后同协程执行。
Thread：把同步重活交给注入的 BlockingRunner（包装 offload.run_blocking），
执行器必须同步返回结果；线程不可硬终止的语义在 cancel 中如实返回 False。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from agentos.application.execution_backends.base import (
    ExecutionResult,
    load_execution_attachments,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall

if TYPE_CHECKING:
    from uuid import UUID

    from agentos.application.ports.execution import ExecutionArtifactStore
    from agentos.domain.execution import Execution

LOGGER = logging.getLogger(__name__)


@runtime_checkable
class EndpointToolExecutorLike(Protocol):
    """AuthorizedToolExecutor 的最小结构签名（依赖 Protocol 不 import 实现）。

    与实现签名逐字对齐（mypy strict 的 Protocol 兼容按参数名与默认值
    双向检查；实现侧全部 keyword 有默认值，协议侧不能带 *args）。
    """

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
        session_id: str | None,
        task_id: str | None,
        attachments: Any,
        user_id: str | None,
        session_tool_names: Any,
        authorization_context: Any,
        operation_id: str | None,
        approval_policy: str,
        approval_timeout_seconds: int,
    ) -> Any: ...


@runtime_checkable
class BlockingRunner(Protocol):
    """同步阻塞调用的 offload 协议（Worker 装配时注入 run_blocking 包装）。"""

    def __call__(self, fn: Callable[[], str]) -> Any: ...


class InlineExecutionBackend:
    """短工具执行 backend：直接走注入的 ToolExecutor。

    授权/审批闸在 AgentLoop 提交前已完成；Execution Worker 侧的执行
    属于「闸后执行」，backend 不重复闸序（执行请求来自数据库内的
    Execution 记录，不是模型直接传入，不存在伪造参数提权）。
    """

    def __init__(
        self,
        *,
        endpoint_executor: EndpointToolExecutorLike,
        tool_call_provider: Callable[[Execution], ToolCall],
        timeout_seconds: float = 30.0,
        artifact_store: ExecutionArtifactStore | None = None,
    ) -> None:
        self._executor = endpoint_executor
        self._tool_call_provider = tool_call_provider
        self._timeout_seconds = timeout_seconds
        self._artifact_store = artifact_store

    async def execute(self, execution: Execution) -> ExecutionResult:
        """执行一次：从 Execution 记录重建 ToolCall，经 ToolExecutor 分派。"""
        call = self._tool_call_provider(execution)
        attachments = await load_execution_attachments(
            execution,
            artifact_store=self._artifact_store,
        )
        result = await asyncio.wait_for(
            self._executor.execute(
                call,
                tenant_id=execution.tenant_id,
                run_id=str(execution.run_id) if execution.run_id else "",
                step_id=execution.step_id or "",
                timeout_seconds=execution.timeout_seconds or self._timeout_seconds,
                session_id=None,
                task_id=str(execution.task_id),
                attachments=attachments,
                user_id=execution.user_id,
                session_tool_names=None,
                authorization_context=None,
                operation_id=None,
                approval_policy="none",
                approval_timeout_seconds=900,
            ),
            timeout=execution.timeout_seconds or self._timeout_seconds,
        )
        return ExecutionResult(output=str(result.output), error=result.error)

    async def cancel(self, execution_id: UUID) -> bool:
        """内联执行随事件循环协程取消；此处无活跃任务句柄，如实返回 False。"""
        LOGGER.warning(
            "内联 backend 无可取消的活跃任务句柄",
            extra={"execution_id": str(execution_id)},
        )
        return False


class ThreadExecutionBackend:
    """同步阻塞工具执行 backend：offload 到专用线程池。

    语义约束（与 offload.py 一致）：线程无法被硬终止——cancel 只能放弃
    等待，线程继续跑完并丢弃结果。适合可容忍继续运行的同步阻塞任务；
    必须硬终止的场景需要 process backend（预留）。
    """

    def __init__(
        self,
        *,
        blocking_fn_provider: Callable[[Execution], Callable[[], str]],
        runner: BlockingRunner,
        timeout_seconds: float = 30.0,
    ) -> None:
        self._blocking_fn_provider = blocking_fn_provider
        self._runner = runner
        self._timeout_seconds = timeout_seconds

    async def execute(self, execution: Execution) -> ExecutionResult:
        """把同步工具函数提交线程池执行。"""
        fn = self._blocking_fn_provider(execution)
        output = await asyncio.wait_for(
            self._runner(fn),
            timeout=execution.timeout_seconds or self._timeout_seconds,
        )
        return ExecutionResult(output=output, error=None)

    async def cancel(self, execution_id: UUID) -> bool:
        """线程不可硬终止：如实返回 False，调用方只能放弃等待。"""
        LOGGER.warning(
            "线程 backend 不可硬终止，取消只能放弃等待",
            extra={"execution_id": str(execution_id)},
        )
        return False


def tool_call_from_execution(
    execution: Execution,
    *,
    args: dict[str, Any] | None = None,
    attachments: list[InlineAttachment] | None = None,
) -> ToolCall:
    """从 Execution 记录重建 ToolCall（Execution 携带 tool_call_id 与 tool_name）。

    args 是 Execution 提交时持久化的调用参数（阶段三 Loop 提交时写入
    executions.result 前置字段或 payload 表；第一阶段由 provider 注入）。
    """
    return ToolCall(
        id=execution.tool_call_id,
        tool_name=execution.tool_name,
        args=args or {},
        call_type="function",
    )
