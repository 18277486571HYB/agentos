"""AIPlatformEmbeddingAdapter: EmbeddingPort via AI platform gRPC CapabilityService.

Calls CapabilityService.Execute with capability='embedding'.
Expected AI platform contract:
  input:  {"texts": ["...", "..."]}
  result: {"vectors": [[0.1, ...], [0.2, ...]]}
Single-text embed() is a thin wrapper over embed_batch().
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

from agentos.application.ports.embedding import EmbeddingError
from agentos.infrastructure.grpc.channel_manager import GrpcChannelManager

LOGGER = logging.getLogger(__name__)

_CAPABILITY_EMBEDDING = "embedding"


class AIPlatformEmbeddingAdapter:
    """EmbeddingPort implementation backed by AI platform gRPC.

    Reuses GrpcChannelManager so the gRPC channel is shared with the model
    provider and not duplicated per adapter instance.
    """

    def __init__(
        self,
        channel_manager: GrpcChannelManager,
        endpoint: str,
        platform_token: str,
        model: str = "text-embedding-v1",
        contract_version: str = "1.0",
    ) -> None:
        self._channel_manager = channel_manager
        self._endpoint = endpoint
        self._platform_token = platform_token
        self._model = model
        self._contract_version = contract_version

    async def embed(self, text: str) -> list[float]:
        """Single-text embed; delegates to embed_batch for code reuse."""
        results = await self.embed_batch([text])
        return results[0]

    async def embed_batch(self, texts: list[str]) -> list[list[float]]:
        """Batch embed; one gRPC round-trip for all texts."""
        if not texts:
            return []

        try:
            from chatmov.platform.capability.v1 import (  # type: ignore[import-not-found]
                capability_pb2,
                capability_pb2_grpc,
            )
            from google.protobuf import struct_pb2  # type: ignore[import-untyped]
            from google.protobuf.json_format import MessageToDict  # type: ignore[import-untyped]
        except ImportError as exc:
            raise EmbeddingError(f"gRPC SDK not available: {exc}") from exc

        request_id = str(uuid.uuid4())
        context = capability_pb2.RequestContext(
            request_id=request_id,
            contract_version=self._contract_version,
        )

        input_struct = struct_pb2.Struct()
        input_struct.update({"texts": texts})

        model_struct = struct_pb2.Struct()
        model_struct.update({"model": self._model})

        invocation = capability_pb2.CapabilityInvocation(
            context=context,
            capability=_CAPABILITY_EMBEDDING,
            model=model_struct,
            input=input_struct,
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
                "embedding gRPC call failed",
                extra={"endpoint": self._endpoint, "request_id": request_id, "count": len(texts)},
            )
            raise EmbeddingError(f"AI platform embedding failed: {exc}") from exc

        result_dict: dict[str, Any] = {}
        if response.result:
            result_dict = MessageToDict(response.result, preserving_proto_field_name=True)

        vectors_raw = result_dict.get("vectors", [])
        if not isinstance(vectors_raw, list) or len(vectors_raw) != len(texts):
            vector_count = len(vectors_raw) if isinstance(vectors_raw, list) else "invalid"
            raise EmbeddingError(
                f"AI platform returned {vector_count} vectors for {len(texts)} inputs"
            )

        try:
            return [[float(v) for v in vec] for vec in vectors_raw]
        except (TypeError, ValueError) as exc:
            raise EmbeddingError(f"Failed to parse embedding vectors: {exc}") from exc
