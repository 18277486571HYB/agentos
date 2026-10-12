"""Model Gateway：统一模型调用入口，隔离具体 Provider SDK。

规则：
- 只依赖 domain/ports.py 中的 ModelGateway Port 和 domain/loop.py 类型。
- 不直接持有任何 Provider SDK 实例；SDK 通过 Provider Adapter 注入。
- 供应商错误不向上层暴露内部细节，统一包装为 ExternalDependencyError。
- 预算检查在调用前完成；token 用量在调用后写入 EventStore（由调用方负责）。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

from agentos.domain.errors import DeadlineExceededError, ExternalDependencyError
from agentos.domain.loop import DeltaCallback, LoopConfig, ModelMessage, ModelResponse

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    """Model-facing description of a tool available to the generic Agent."""

    name: str
    description: str = ""
    input_schema: dict[str, Any] = field(default_factory=dict)


class ModelGateway:
    """统一模型推理入口，委托给 Provider Adapter 执行实际调用。

    使用方式：
        gateway = ModelGateway(adapter=anthropic_adapter)
        response = await gateway.complete(messages=..., model_config=..., loop_config=...)

    超时：使用 loop_config 中的参数和 asyncio.wait_for 强制截止。
    重试：可重试错误自动重试，最多 max_retries 次，使用指数退避。
    """

    _MAX_RETRIES = 3
    _BASE_DELAY_SECONDS = 1.0

    def __init__(self, adapter: ProviderAdapter) -> None:
        self._adapter = adapter

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 60.0,
    ) -> ModelResponse:
        """单次非流式推理，带超时和重试。"""
        last_exc: Exception | None = None

        for attempt in range(self._MAX_RETRIES):
            try:
                response = await asyncio.wait_for(
                    self._adapter.complete(
                        messages=messages,
                        tools=tools,
                        model_config=model_config,
                    ),
                    timeout=timeout_seconds,
                )
                return response
            except TimeoutError as exc:
                raise DeadlineExceededError(
                    "model_complete", timeout_seconds=timeout_seconds
                ) from exc
            except ExternalDependencyError as exc:
                if not exc.retryable or attempt == self._MAX_RETRIES - 1:
                    raise
                last_exc = exc
                delay = self._BASE_DELAY_SECONDS * (2**attempt)
                LOGGER.warning(
                    "模型调用失败，第 %d 次重试，等待 %.1fs",
                    attempt + 1,
                    delay,
                    extra={"model_config": str(model_config)},
                )
                await asyncio.sleep(delay)
            except Exception as exc:
                # 其他异常不重试，包装后向上抛
                raise ExternalDependencyError(
                    service_name="model_provider",
                    retryable=False,
                ) from exc

        raise last_exc or ExternalDependencyError("model_provider", retryable=False)

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 120.0,
    ) -> AsyncIterator[str]:
        """流式推理，逐 token 返回 delta 字符串。"""
        try:
            async with asyncio.timeout(timeout_seconds):
                async for delta in self._adapter.stream_complete(
                    messages=messages, model_config=model_config
                ):
                    yield delta
        except TimeoutError as exc:
            raise DeadlineExceededError(
                "model_stream_complete", timeout_seconds=timeout_seconds
            ) from exc
        except Exception as exc:
            raise ExternalDependencyError(
                service_name="model_provider_stream",
                retryable=False,
            ) from exc

    async def stream_complete_response(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
        loop_config: LoopConfig,
        timeout_seconds: float = 120.0,
        on_delta: DeltaCallback | None = None,
    ) -> ModelResponse:
        """聚合结构化流式响应，保留 assistant tool calls。"""
        method = getattr(self._adapter, "stream_complete_response", None)
        if method is None:
            content_parts: list[str] = []
            async for delta in self.stream_complete(
                messages=messages,
                model_config=model_config,
                loop_config=loop_config,
                timeout_seconds=timeout_seconds,
            ):
                content_parts.append(delta)
                if on_delta is not None:
                    await on_delta("content", delta)
            return ModelResponse(content="".join(content_parts))
        try:
            return await asyncio.wait_for(
                method(
                    messages=messages,
                    tools=tools,
                    model_config=model_config,
                    on_delta=on_delta,
                ),
                timeout=timeout_seconds,
            )
        except TimeoutError as exc:
            raise DeadlineExceededError(
                "model_stream_complete", timeout_seconds=timeout_seconds
            ) from exc
        except ExternalDependencyError:
            raise
        except Exception as exc:
            raise ExternalDependencyError(
                service_name="model_provider_stream", retryable=False
            ) from exc


class ProviderAdapter:
    """Provider SDK 适配器接口；具体实现由基础设施层注入。"""

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
    ) -> ModelResponse:
        """非流式推理接口。"""
        raise NotImplementedError("ProviderAdapter.complete 未实现")

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
    ) -> AsyncIterator[str]:
        """流式推理接口，逐 token yield delta。"""
        raise NotImplementedError("ProviderAdapter.stream_complete 未实现")
        yield  # 使方法成为 AsyncGenerator（类型检查用）
