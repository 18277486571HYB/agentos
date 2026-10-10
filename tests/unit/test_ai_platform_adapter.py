from types import SimpleNamespace

from google.protobuf.struct_pb2 import Struct

from agentos.infrastructure.grpc.ai_platform_adapter import AIPlatformProviderAdapter
from agentos.infrastructure.grpc.channel_manager import GrpcChannelManager


def _adapter() -> AIPlatformProviderAdapter:
    return AIPlatformProviderAdapter(
        channel_manager=GrpcChannelManager(),
        endpoint="127.0.0.1:8110",
        platform_token="test-token",
    )


def test_parse_execute_response_reads_local_mock_text_field() -> None:
    result = Struct()
    result.update({"text": "echoed response", "finish_reason": "stop"})

    response = SimpleNamespace(result=result)

    parsed = _adapter()._parse_execute_response(response)

    assert parsed.content == "echoed response"
    assert parsed.finish_reason == "stop"
    assert parsed.tool_calls == ()
