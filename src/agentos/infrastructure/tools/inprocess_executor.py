"""InProcessToolExecutor：In-Process 工具执行器，直接调用注册的 Python 函数。

适用于 runtime_endpoint 以 'inprocess://' 开头的工具（内置工具）。
不走网络，不需要任何外部凭据。

执行器只负责：查注册表 → 组装受信任上下文 → 调用函数 → 包装结果。
上下文里的附件解析器由注入的 ``AttachmentResolverFactory`` 构造，执行器自身
不 import、也不了解任何具体的附件解析实现。

注册约定：工具函数可以是 async 或同步的。同步函数自动进专用线程池执行
（同步代码无法被事件循环打断，直接调用会阻塞续租/恢复扫描等全部后台协程），
因此同步工具必须是纯计算——不能调用 ``ctx`` 上的 async 方法
（attachment_resolver / artifact_sink 在线程内不可用）。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from agentos.application.ports.tool_executor import (
    ToolNotFoundError,
    ToolTimeoutError,
)
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.infrastructure.tools.offload import run_blocking
from agentos.infrastructure.tools.tool_context import (
    ArtifactSinkFactory,
    AttachmentResolverFactory,
    ToolInvocationContext,
)

LOGGER = logging.getLogger(__name__)

# In-Process 工具函数类型：接收 (args, ctx)，返回 str 输出。
# 允许同步返回：执行器自动 offload 到专用线程池。
ToolFn = Callable[[dict[str, Any], ToolInvocationContext], "str | Awaitable[str]"]

# 全局注册表：工具名 → 处理函数
_REGISTRY: dict[str, ToolFn] = {}


def register_tool(name: str) -> Callable[[ToolFn], ToolFn]:
    """装饰器：把一个 in-process 工具函数注册到全局注册表。

    重复注册同名工具时覆盖旧函数，保证模块重新导入时幂等。
    """

    def _decorator(fn: ToolFn) -> ToolFn:
        _REGISTRY[name] = fn
        return fn

    return _decorator


class InProcessToolExecutor:
    """执行 runtime_endpoint='inprocess://...' 的内置工具，不走网络。"""

    def __init__(
        self,
        attachment_resolver_factory: AttachmentResolverFactory | None = None,
        artifact_sink_factory: ArtifactSinkFactory | None = None,
    ) -> None:
        self._attachment_resolver_factory = attachment_resolver_factory
        self._artifact_sink_factory = artifact_sink_factory

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
        session_id: str | None = None,
        task_id: str | None = None,
        user_id: str | None = None,
        attachments: list[InlineAttachment] | None = None,
    ) -> ToolResult:
        fn = _REGISTRY.get(call.tool_name)
        if fn is None:
            raise ToolNotFoundError(
                f"内置工具 {call.tool_name!r} 未注册，请确认 builtin_plugins 已初始化"
            )
        resolver = (
            self._attachment_resolver_factory.build(attachments)
            if self._attachment_resolver_factory is not None
            else None
        )
        sink = (
            self._artifact_sink_factory.build(
                tenant_id=tenant_id,
                session_id=session_id,
                task_id=task_id,
                run_id=run_id,
                step_id=step_id,
            )
            if self._artifact_sink_factory is not None
            else None
        )
        ctx = ToolInvocationContext(
            tenant_id=tenant_id,
            session_id=session_id,
            task_id=task_id,
            user_id=user_id,
            attachment_resolver=resolver,
            artifact_sink=sink,
        )
        try:
            if inspect.iscoroutinefunction(fn):
                output = await asyncio.wait_for(fn(call.args, ctx), timeout=timeout_seconds)
            else:
                # 同步工具自动进专用线程池：同步代码无法被事件循环打断，
                # 直接调用会阻塞续租/恢复扫描等全部后台协程。
                output = await asyncio.wait_for(
                    run_blocking(lambda: fn(call.args, ctx)), timeout=timeout_seconds
                )
            return ToolResult(tool_call_id=call.id, output=str(output), error=None)
        except TimeoutError as exc:
            raise ToolTimeoutError(
                f"内置工具 {call.tool_name!r} 执行超时（{timeout_seconds}s）"
            ) from exc
        except Exception:
            LOGGER.warning(
                "内置工具执行异常",
                extra={"tool_name": call.tool_name},
                exc_info=True,
            )
            return ToolResult(tool_call_id=call.id, output="", error="tool_execution_error")


def is_inprocess(runtime_endpoint: str) -> bool:
    """判断工具是否走 In-Process 路径。"""
    return runtime_endpoint.startswith("inprocess://")
