"""GrpcToolWorkerExecutor：通过 gRPC 调用工具插件进程执行工具。

执行链路：
  ToolCall → 查 ToolRepository 取 runtime_endpoint
           → ExecutionCapabilityIssuer 签发短期 capability token
           → GrpcChannelManager 发起 gRPC 调用
           → 返回 ToolResult

规则：
- 不在 Executor 内保存任何业务状态；每次调用是独立的无状态操作。
- capability token 绑定 tenant_id + operation_id，防止重放攻击。
- gRPC 错误包装为 ToolExecutorError，不向上层泄露内部细节。
- 使用 chat-common CapabilityService.Execute 作为工具调用的 gRPC 接口。
"""

from __future__ import annotations

import json
import logging
import uuid
from typing import TYPE_CHECKING, Any

from agentos.application.ports.tool_executor import ToolExecutorError, ToolTimeoutError
from agentos.domain.capability import ExecutionCapabilityIssuer
from agentos.domain.errors import ExternalDependencyError
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.loop import ToolCall, ToolResult
from agentos.infrastructure.grpc.channel_manager import GrpcChannelManager

if TYPE_CHECKING:
    from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor

LOGGER = logging.getLogger(__name__)


class GrpcToolWorkerExecutor:
    """通过 gRPC 调用工具插件进程，实现 ToolExecutorPort。

    使用方式：
        executor = GrpcToolWorkerExecutor(
            channel_manager=channel_manager,
            tool_registry=tool_registry_service,
            capability_issuer=issuer,
        )
        result = await executor.execute(tool_call, tenant_id=..., run_id=..., step_id=..., timeout_seconds=30)
    """

    def __init__(
        self,
        channel_manager: GrpcChannelManager,
        tool_registry: "ToolRegistryService",
        capability_issuer: ExecutionCapabilityIssuer,
        inprocess_executor: InProcessToolExecutor | None = None,
    ) -> None:
        self._channels = channel_manager
        self._registry = tool_registry
        self._issuer = capability_issuer
        self._inprocess_executor = inprocess_executor

    def _default_inprocess_executor(self) -> InProcessToolExecutor:
        """未注入内置执行器时，构造带附件解析工厂的默认实例（延迟 import）。"""
        from agentos.infrastructure.tools.inline_attachment_resolver import (
            InlineAttachmentResolverFactory,
        )
        from agentos.infrastructure.tools.inprocess_executor import InProcessToolExecutor

        return InProcessToolExecutor(InlineAttachmentResolverFactory())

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
        attachments: list[InlineAttachment] | None = None,
    ) -> ToolResult:
        """执行工具调用；内置工具走 In-Process，外部工具走 gRPC。"""
        from agentos.application.tool_registry_service import ToolRegistryService
        from agentos.domain.errors import NotFoundError
        from agentos.infrastructure.tools.inprocess_executor import is_inprocess

        # 1. 查工具注册表，获取 runtime_endpoint
        try:
            tool = self._registry.get_callable_tool(tenant_id=tenant_id, name=call.tool_name)
        except NotFoundError as exc:
            raise ToolExecutorError(f"工具 {call.tool_name!r} 不存在或不可调用") from exc

        endpoint = tool.runtime_endpoint
        if not endpoint:
            raise ToolExecutorError(f"工具 {call.tool_name!r} 未配置 runtime_endpoint，无法调用")

        # 2. 内置工具（inprocess://）直接走 In-Process 执行器，不消耗 capability token
        if is_inprocess(endpoint):
            executor = self._inprocess_executor or self._default_inprocess_executor()
            return await executor.execute(
                call,
                tenant_id=tenant_id,
                run_id=run_id,
                step_id=step_id,
                timeout_seconds=timeout_seconds,
                session_id=session_id,
                task_id=task_id,
                attachments=attachments,
            )

        # 2. 颁发短期 capability token
        operation_id = call.id  # tool_call_id 作为 operation_id
        capability = self._issuer.issue(
            tenant_id=tenant_id,
            run_id=uuid.UUID(run_id) if not isinstance(run_id, uuid.UUID) else run_id,
            step_id=step_id,
            tool_name=call.tool_name,
            operation_id=operation_id,
            ttl_seconds=int(timeout_seconds) + 60,
        )

        # 3. 注册 endpoint（幂等，已注册时跳过）
        try:
            from agentos.infrastructure.grpc.channel_manager import ChannelConfig

            self._channels.register(ChannelConfig(endpoint=endpoint, use_tls=True))
        except Exception:
            pass

        # 4. 发起 gRPC 调用
        try:
            import asyncio

            from google.protobuf import struct_pb2  # type: ignore[import-untyped]
            from google.protobuf.json_format import MessageToDict  # type: ignore[import-untyped]
            from chatmov.platform.capability.v1 import (  # type: ignore[import-untyped]
                capability_pb2,
                capability_pb2_grpc,
            )

            context = capability_pb2.RequestContext(
                request_id=operation_id,
                contract_version="1.0",
            )
            input_struct = struct_pb2.Struct()
            input_struct.update({"args": call.args, "operation_id": operation_id})
            model_struct = struct_pb2.Struct()
            invocation = capability_pb2.CapabilityInvocation(
                context=context,
                capability=f"tool:{call.tool_name}",
                model=model_struct,
                input=input_struct,
            )
            request = capability_pb2.ExecuteRequest(invocation=invocation)

            async with self._channels.channel(endpoint) as channel:
                stub = capability_pb2_grpc.CapabilityServiceStub(channel)
                try:
                    response = await asyncio.wait_for(
                        stub.Execute(
                            request,
                            metadata=[
                                ("authorization", f"Bearer {capability.capability_token}"),
                                ("x-tenant-id", tenant_id),
                            ],
                        ),
                        timeout=timeout_seconds,
                    )
                except asyncio.TimeoutError as exc:
                    raise ToolTimeoutError(
                        f"工具 {call.tool_name!r} 调用超时（{timeout_seconds}s）"
                    ) from exc

            result_dict: dict[str, Any] = (
                MessageToDict(response.result, preserving_proto_field_name=True)
                if response.result
                else {}
            )
            output = result_dict.get("output", json.dumps(result_dict, ensure_ascii=False))
            return ToolResult(
                tool_call_id=call.id,
                output=str(output),
                error=None,
            )

        except (ToolExecutorError, ToolTimeoutError):
            raise
        except ImportError as exc:
            raise ToolExecutorError(
                "grpcio 或 chat-platform-grpc-python 未安装，无法调用工具插件"
            ) from exc
        except Exception as exc:
            LOGGER.warning(
                "工具调用 gRPC 异常",
                extra={
                    "tool_name": call.tool_name,
                    "endpoint": endpoint,
                    "operation_id": operation_id,
                },
                exc_info=True,
            )
            raise ToolExecutorError(f"工具 {call.tool_name!r} 执行失败：{exc}") from exc


# 类型提示用别名，避免循环引用
class ToolRegistryService:
    def get_callable_tool(self, *, tenant_id: str, name: str) -> Any:  # type: ignore[return]
        ...
