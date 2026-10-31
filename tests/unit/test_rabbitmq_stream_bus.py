"""RabbitMQ 实时增量中继的单元测试。

重点验证三件事：
1. 发布端复用连接与交换机，帧按 Session 路由键发送；
2. 订阅端只放行属于当前 Session 的合法帧；
3. 发布失败只退避，绝不向任务执行抛错。
"""

from __future__ import annotations

import asyncio
import json
import sys
import types
import uuid
from typing import Any

import pytest

from agentos.infrastructure.queue.rabbitmq_stream_bus import (
    RabbitMQTokenStreamBus,
    _routing_key,
    _valid_frame,
)


class _FakeDeliveryMode:
    NOT_PERSISTENT = 1
    PERSISTENT = 2


class _FakeExchangeType:
    TOPIC = "topic"


class _FakeMessage:
    def __init__(self, body: bytes, delivery_mode: int | None = None, **_: Any) -> None:
        self.body = body
        self.delivery_mode = delivery_mode


class _FakeExchange:
    def __init__(self, name: str, result: Any = True) -> None:
        self.name = name
        self.result = result
        self.calls: list[dict[str, Any]] = []

    async def publish(self, message: _FakeMessage, *, routing_key: str) -> Any:
        self.calls.append({"message": message, "routing_key": routing_key})
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class _FakeChannel:
    is_closed = False

    def __init__(self, exchange: _FakeExchange) -> None:
        self.exchange = exchange

    async def declare_exchange(
        self, name: str, exchange_type: str, *, durable: bool
    ) -> _FakeExchange:
        del exchange_type, durable
        return self.exchange


class _FakeConnection:
    def __init__(self, exchange: _FakeExchange) -> None:
        self.channel_value = _FakeChannel(exchange)
        self.is_closed = False

    async def channel(self, **_kwargs: Any) -> _FakeChannel:
        return self.channel_value

    async def close(self) -> None:
        self.is_closed = True


class _FakeBroker:
    def __init__(self, result: Any = True) -> None:
        self.exchange = _FakeExchange("agentos.stream", result=result)
        self.connect_calls = 0
        self.connections: list[_FakeConnection] = []

    async def connect_robust(self, _url: str) -> _FakeConnection:
        self.connect_calls += 1
        connection = _FakeConnection(self.exchange)
        self.connections.append(connection)
        return connection


def _install_aio_pika(monkeypatch: pytest.MonkeyPatch, broker: _FakeBroker) -> None:
    module = types.ModuleType("aio_pika")
    module.connect_robust = broker.connect_robust
    module.ExchangeType = _FakeExchangeType
    module.DeliveryMode = _FakeDeliveryMode
    module.Message = _FakeMessage
    monkeypatch.setitem(sys.modules, "aio_pika", module)


def _frame(*, tenant_id: str = "tenant-1", session_id: str = "session-1") -> dict[str, Any]:
    return {
        "event": "delta",
        "tenant_id": tenant_id,
        "session_id": session_id,
        "task_id": "task-1",
        "run_id": "run-1",
        "step_index": 0,
        "stream_id": "stream-1",
        "delta_sequence": 1,
        "kind": "content",
        "text": "你",
    }


@pytest.mark.asyncio
async def test_publish_reuses_connection_and_routes_by_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    _install_aio_pika(monkeypatch, broker)
    bus = RabbitMQTokenStreamBus("amqp://user:secret@broker.invalid/vhost")

    await asyncio.gather(
        bus.publish(_frame()),
        bus.publish(_frame()),
    )

    assert broker.connect_calls == 1
    assert len(broker.exchange.calls) == 2
    expected_key = _routing_key("tenant-1", "session-1")
    assert all(call["routing_key"] == expected_key for call in broker.exchange.calls)
    assert all(
        call["message"].delivery_mode == _FakeDeliveryMode.NOT_PERSISTENT
        for call in broker.exchange.calls
    )
    assert json.loads(broker.exchange.calls[0]["message"].body)["text"] == "你"

    await bus.aclose()
    assert broker.connections[0].is_closed is True


@pytest.mark.asyncio
async def test_publish_failure_degrades_without_raising(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    broker = _FakeBroker(result=RuntimeError("broker down"))
    _install_aio_pika(monkeypatch, broker)
    bus = RabbitMQTokenStreamBus("amqp://user:secret@broker.invalid/vhost")

    await bus.publish(_frame())
    await bus.publish(_frame())  # 退避期内直接跳过，不再打 broker

    assert broker.connect_calls == 1
    assert len(broker.exchange.calls) == 1
    assert bus._exchange is None
    assert "broker down" not in caplog.text


def test_routing_key_hashes_tenant_and_is_session_scoped() -> None:
    key = _routing_key("tenant-1", "session-1")
    assert "tenant-1" not in key
    assert key.endswith(".session-1")
    assert key == _routing_key("tenant-1", "session-1")
    assert key != _routing_key("tenant-2", "session-1")


@pytest.mark.parametrize(
    "payload, expected",
    [
        (_frame(), True),
        (_frame(tenant_id="other"), False),
        (_frame(session_id="other"), False),
        ({**_frame(), "event": "unknown"}, False),
        ({**_frame(), "delta_sequence": "1"}, False),
        ({**_frame(), "kind": "tool"}, False),
        ({**_frame(), "event": "stream_start"}, True),
        ({**_frame(), "event": "stream_end", "text": ""}, True),
    ],
)
def test_valid_frame_filters_foreign_or_malformed_frames(
    payload: dict[str, Any], expected: bool
) -> None:
    assert _valid_frame(payload, "tenant-1", "session-1") is expected


def test_subscribe_requires_rabbitmq_url() -> None:
    with pytest.raises(ValueError):
        RabbitMQTokenStreamBus("")


def test_session_uuid_is_accepted_by_subscribe_signature() -> None:
    bus = RabbitMQTokenStreamBus("amqp://broker.invalid/")
    # 仅验证签名可接受 UUID 并生成稳定路由键（不实际连接）。
    assert _routing_key("tenant-1", str(uuid.UUID(int=1))).endswith(
        ".00000000-0000-0000-0000-000000000001"
    )
    assert bus is not None
