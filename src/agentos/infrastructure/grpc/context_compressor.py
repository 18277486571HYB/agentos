"""AIPlatformContextCompressor: ContextCompressorPort via AI platform gRPC CapabilityService.

Calls CapabilityService.Execute with capability='chat' and a system prompt that
instructs the model to produce a compact summary of the supplied conversation history.

Expected AI platform contract (same as the model provider):
  input:  {"messages": [{"role": "...", "content": "..."}]}
  result: {"content": "...", "finish_reason": "stop"}
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

from agentos.application.ports.context_compressor import ContextCompressorError
from agentos.domain.loop import ModelMessage
from agentos.infrastructure.grpc.channel_manager import GrpcChannelManager

LOGGER = logging.getLogger(__name__)

_CAPABILITY_CHAT = "text.generate"

# System prompt injected before the conversation history so the model knows its job.
_COMPRESS_SYSTEM_PROMPT = (
    "You are a context compactor. Summarize the conversation history below into a "
    "single, dense paragraph that preserves all key decisions, tool call outcomes, "
    "current execution state, and any open questions. Write in third person, past "
    "tense. Do not include role labels. Output only the summary text, nothing else."
)


class AIPlatformContextCompressor:
    """ContextCompressorPort backed by AI platform gRPC.

    Reuses GrpcChannelManager and the same CapabilityService.Execute RPC used
    by AIPlatformProviderAdapter, so no new connection is needed.
    """

    def __init__(
        self,
        channel_manager: GrpcChannelManager,
        endpoint: str,
        platform_token: str,
        model: str = "claude-sonnet-5",
        contract_version: str = "1.0",
    ) -> None:
        self._channel_manager = channel_manager
        self._endpoint = endpoint
        self._platform_token = platform_token
        self._model = model
        self._contract_version = contract_version

    async def compress(
        self,
        messages: list[ModelMessage],
        *,
        tenant_id: str,
    ) -> str:
        """Compress messages into a summary string via a single gRPC call."""
        try:
            from chatmov.platform.capability.v1 import (  # type: ignore[import-not-found]
                capability_pb2,
                capability_pb2_grpc,
            )
            from google.protobuf import struct_pb2  # type: ignore[import-untyped]
            from google.protobuf.json_format import MessageToDict  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ContextCompressorError(f"gRPC SDK not available: {exc}") from exc

        request_id = str(uuid.uuid4())
        context = capability_pb2.RequestContext(
            request_id=request_id,
            contract_version=self._contract_version,
        )

        # Build message list: inject compress system prompt first, then history
        messages_payload: list[dict[str, Any]] = [
            {"role": "system", "content": _COMPRESS_SYSTEM_PROMPT},
        ]
        for msg in messages:
            entry: dict[str, Any] = {"role": msg.role.value, "content": msg.content}
            if msg.tool_call_id:
                entry["tool_call_id"] = msg.tool_call_id
            messages_payload.append(entry)

        input_struct = struct_pb2.Struct()
        input_struct.update({"messages": messages_payload})

        model_struct = struct_pb2.Struct()
        model_struct.update({"model": self._model, "capability": _CAPABILITY_CHAT})

        invocation = capability_pb2.CapabilityInvocation(
            context=context,
            capability=_CAPABILITY_CHAT,
            model=model_struct,
            input=input_struct,
        )
        execute_request = capability_pb2.ExecuteRequest(invocation=invocation)

        try:
            async with self._channel_manager.channel(self._endpoint) as channel:
                stub = capability_pb2_grpc.CapabilityServiceStub(channel)
                response = await stub.Execute(
                    execute_request,
                    metadata=[
                        ("authorization", f"Bearer {self._platform_token}"),
                        ("x-tenant-id", tenant_id),
                    ],
                )
        except Exception as exc:
            LOGGER.warning(
                "context compressor gRPC call failed",
                extra={"endpoint": self._endpoint, "request_id": request_id},
            )
            raise ContextCompressorError(f"AI platform compression failed: {exc}") from exc

        result_dict: dict[str, Any] = {}
        if response.result:
            result_dict = MessageToDict(response.result, preserving_proto_field_name=True)

        content = str(result_dict.get("content", result_dict.get("text", ""))).strip()
        if not content:
            raise ContextCompressorError("AI platform returned empty summary")

        LOGGER.debug(
            "context compressed",
            extra={
                "request_id": request_id,
                "input_messages": len(messages),
                "summary_chars": len(content),
            },
        )
        return content
