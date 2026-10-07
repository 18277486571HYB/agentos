"""InProcessToolExecutor：In-Process 工具执行器，直接调用注册的 Python 函数。

适用于 runtime_endpoint 以 'inprocess://' 开头的工具（内置工具）。
不走 gRPC，不消耗 capability token，不依赖 AI 中台。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from agentos.application.ports.tool_executor import (
    ToolNotFoundError,
    ToolTimeoutError,
)
from agentos.domain.loop import ToolCall, ToolResult

LOGGER = logging.getLogger(__name__)

# In-Process 工具函数类型：接收 args dict，返回 str 输出
ToolFn = Callable[[dict[str, Any]], Awaitable[str]]

# 全局注册表：工具名 → 处理函数
_REGISTRY: dict[str, ToolFn] = {}


def register_tool(name: str) -> Callable[[ToolFn], ToolFn]:
    """装饰器：将函数注册为 In-Process 工具。"""

    def decorator(fn: ToolFn) -> ToolFn:
        _REGISTRY[name] = fn
        return fn

    return decorator


class InProcessToolExecutor:
    """执行 runtime_endpoint='inprocess://...' 的内置工具，不走网络。"""

    async def execute(
        self,
        call: ToolCall,
        *,
        tenant_id: str,
        run_id: str,
        step_id: str,
        timeout_seconds: float,
    ) -> ToolResult:
        fn = _REGISTRY.get(call.tool_name)
        if fn is None:
            raise ToolNotFoundError(
                f"内置工具 {call.tool_name!r} 未注册，请确认 builtin_plugins 已初始化"
            )
        try:
            output = await asyncio.wait_for(fn(call.args), timeout=timeout_seconds)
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
