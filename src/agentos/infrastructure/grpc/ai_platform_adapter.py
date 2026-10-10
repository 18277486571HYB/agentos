"""AIPlatformProviderAdapter：通过 gRPC 调用 AI 中台（chat-common CapabilityService）。

规则：
- 调用 chatmov.platform.capability.v1.CapabilityService.Execute / StreamExecute。
- 不直接依赖 Anthropic / OpenAI SDK；供应商路由由 AI 中台负责。
- 供应商错误包装为 ExternalDependencyError，不向上层泄露内部细节。
- gRPC Channel 通过 GrpcChannelManager 复用，不在每次调用时新建连接。
- model_config 中的 model 字段映射到 CapabilityInvocation.model（Struct），
  capability 字段默认为 "chat" 对应文本对话能力。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import AsyncIterator
from typing import Any

from agentos.domain.errors import ExternalDependencyError
from agentos.domain.loop import ModelMessage, ModelResponse, ToolCall
from agentos.infrastructure.grpc.channel_manager import GrpcChannelManager
from agentos.runtime.model_gateway import ProviderAdapter

LOGGER = logging.getLogger(__name__)

# CapabilityService capability 名称：文本生成
_CAPABILITY_CHAT = "text.generate"
# 流式响应中标记完成的 completed 标志
_STREAM_COMPLETED = True


class AIPlatformProviderAdapter(ProviderAdapter):
    """通过 gRPC 调用 AI 中台 CapabilityService 的 ProviderAdapter 实现。

    使用方式：
        channel_manager.register(ChannelConfig(endpoint="ai-platform:50051"))
        adapter = AIPlatformProviderAdapter(
            channel_manager=channel_manager,
            endpoint="ai-platform:50051",
            platform_token="内部服务 token，来自 SecretRef 解析",
        )
        gateway = ModelGateway(adapter=adapter)
    """

    def __init__(
        self,
        channel_manager: GrpcChannelManager,
        endpoint: str,
        platform_token: str,
        contract_version: str = "1.0",
    ) -> None:
        self._channel_manager = channel_manager
        self._endpoint = endpoint
        self._platform_token = platform_token
        self._contract_version = contract_version

    async def complete(
        self,
        *,
        messages: list[ModelMessage],
        tools: list[Any],
        model_config: dict[str, Any],
    ) -> ModelResponse:
        """非流式推理：调用 CapabilityService.Execute，返回完整 ModelResponse。"""
        try:
            # grpcio 在集成阶段引入，此处延迟导入避免启动时崩溃
            from chatmov.platform.capability.v1 import (  # type: ignore[import-not-found]
                capability_pb2,
                capability_pb2_grpc,
            )
            from google.protobuf import struct_pb2  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ExternalDependencyError(
                service_name="ai_platform_grpc",
                retryable=False,
            ) from exc

        request_id = str(uuid.uuid4())
        invocation = self._build_invocation(
            messages=messages,
            model_config=model_config,
            request_id=request_id,
            struct_pb2=struct_pb2,
            capability_pb2=capability_pb2,
        )
        execute_request = capability_pb2.ExecuteRequest(invocation=invocation)

        try:
            async with self._channel_manager.channel(self._endpoint) as channel:
                stub = capability_pb2_grpc.CapabilityServiceStub(channel)
                response = await stub.Execute(
                    execute_request,
                    metadata=[("authorization", f"Bearer {self._platform_token}")],
                )
        except Exception as exc:
            LOGGER.warning(
                "AI 中台 gRPC 调用失败",
                extra={"endpoint": self._endpoint, "request_id": request_id},
            )
            raise ExternalDependencyError(
                service_name="ai_platform",
                operation_id=request_id,
                retryable=True,
            ) from exc

        return self._parse_execute_response(response)

    async def stream_complete(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
    ) -> AsyncIterator[str]:
        """流式推理：调用 CapabilityService.StreamExecute，逐 token yield delta。"""
        try:
            from chatmov.platform.capability.v1 import (
                capability_pb2,
                capability_pb2_grpc,
            )
            from google.protobuf import struct_pb2
        except ImportError as exc:
            raise ExternalDependencyError(
                service_name="ai_platform_grpc",
                retryable=False,
            ) from exc

        request_id = str(uuid.uuid4())
        invocation = self._build_invocation(
            messages=messages,
            model_config=model_config,
            request_id=request_id,
            struct_pb2=struct_pb2,
            capability_pb2=capability_pb2,
        )
        execute_request = capability_pb2.ExecuteRequest(invocation=invocation)

        try:
            async with self._channel_manager.channel(self._endpoint) as channel:
                stub = capability_pb2_grpc.CapabilityServiceStub(channel)
                async for chunk in stub.StreamExecute(
                    execute_request,
                    metadata=[("authorization", f"Bearer {self._platform_token}")],
                ):
                    if chunk.data:
                        yield chunk.data
                    if chunk.completed:
                        break
        except Exception as exc:
            LOGGER.warning(
                "AI 中台 gRPC 流式调用失败",
                extra={"endpoint": self._endpoint, "request_id": request_id},
            )
            raise ExternalDependencyError(
                service_name="ai_platform_stream",
                operation_id=request_id,
                retryable=False,
            ) from exc

    def _build_invocation(
        self,
        *,
        messages: list[ModelMessage],
        model_config: dict[str, Any],
        request_id: str,
        struct_pb2: Any,
        capability_pb2: Any,
    ) -> Any:
        """将 messages 和 model_config 序列化为 CapabilityInvocation。"""
        context = capability_pb2.RequestContext(
            request_id=request_id,
            contract_version=self._contract_version,
        )

        # messages 列表序列化为 Struct input
        messages_list = [
            {
                "role": msg.role.value,
                "content": msg.content,
                **({"tool_call_id": msg.tool_call_id} if msg.tool_call_id else {}),
            }
            for msg in messages
        ]
        input_struct = struct_pb2.Struct()
        input_struct.update({"messages": messages_list})

        # model_config 映射到 model Struct
        model_struct = struct_pb2.Struct()
        model_struct.update(model_config)

        capability = str(model_config.get("capability", _CAPABILITY_CHAT))

        return capability_pb2.CapabilityInvocation(
            context=context,
            capability=capability,
            model=model_struct,
            input=input_struct,
        )

    def _parse_execute_response(self, response: Any) -> ModelResponse:
        """将 ExecuteResponse.result Struct 解析为 ModelResponse。"""
        from google.protobuf.json_format import MessageToDict  # type: ignore[import-untyped]

        result_dict: dict[str, Any] = {}
        if response.result:
            result_dict = MessageToDict(response.result, preserving_proto_field_name=True)

        content = str(result_dict.get("content", result_dict.get("text", "")))
        finish_reason = str(result_dict.get("finish_reason", "stop"))

        # 解析工具调用（AI 中台返回 tool_calls 列表时）
        tool_calls_raw = result_dict.get("tool_calls", [])
        tool_calls = tuple(
            ToolCall(
                id=str(tc.get("id", str(uuid.uuid4()))),
                tool_name=str(tc.get("name", "")),
                args=tc.get("arguments", {}),
            )
            for tc in (tool_calls_raw if isinstance(tool_calls_raw, list) else [])
        )

        return ModelResponse(
            content=content,
            tool_calls=tool_calls,
            finish_reason=finish_reason,
        )
