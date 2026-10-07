from __future__ import annotations

import asyncio
import logging
import sys
import types
from dataclasses import dataclass
from typing import Any

import pytest

from agentos.infrastructure.queue.rabbitmq_consumer import RabbitMQConsumer
from agentos.infrastructure.queue.rabbitmq_producer import RabbitMQProducer
from agentos.worker.event_index_consumer import EventIndexConsumer
from agentos.worker.message import RetryPolicy, TaskAction, TaskMessage


class _FakeDeliveryMode:
    PERSISTENT = 2


class _FakeExchangeType:
    TOPIC = "topic"
    DIRECT = "direct"


class _FakeMessage:
    def __init__(
        self,
        body: bytes,
        delivery_mode: int | None = None,
        headers: dict[str, Any] | None = None,
        content_type: str | None = None,
        message_id: str | None = None,
        events: list[str] | None = None,
        **_: Any,
    ) -> None:
        self.body = body
        self.delivery_mode = delivery_mode
        self.headers = headers or {}
        self.content_type = content_type
        self.message_id = message_id
        self.acks = 0
        self.nacks: list[bool] = []
        self.events = events if events is not None else []

    async def ack(self) -> None:
        self.acks += 1
        self.events.append("ack")

    async def nack(self, *, requeue: bool = False) -> None:
        self.nacks.append(requeue)
        self.events.append(f"nack:{requeue}")


class _UnroutableError(RuntimeError):
    pass


class _FakeExchange:
    def __init__(
        self,
        name: str = "exchange",
        result: Any = True,
        events: list[str] | None = None,
    ) -> None:
        self.name = name
        self.result = result
        self.events = events if events is not None else []
        self.calls: list[dict[str, Any]] = []

    async def publish(
        self,
        message: _FakeMessage,
        *,
        routing_key: str,
        mandatory: bool,
        **kwargs: Any,
    ) -> Any:
        timeout = kwargs["timeout"]
        self.calls.append(
            {
                "message": message,
                "routing_key": routing_key,
                "mandatory": mandatory,
                "timeout": timeout,
            }
        )
        self.events.append("publish")
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class _FakeQueue:
    def __init__(self, name: str, iterator: Any = None) -> None:
        self.name = name
        self.iterator_value = iterator
        self.bindings: list[tuple[Any, str]] = []
        self.arguments: dict[str, Any] | None = None

    async def bind(self, exchange: _FakeExchange, *, routing_key: str) -> None:
        self.bindings.append((exchange, routing_key))

    def iterator(self) -> Any:
        if self.iterator_value is None:
            raise AssertionError("测试队列未配置迭代器")
        return self.iterator_value


class _FakeChannel:
    def __init__(self, queue: _FakeQueue | None = None) -> None:
        self.is_closed = False
        self.channel_kwargs: dict[str, Any] | None = None
        self.qos: dict[str, Any] | None = None
        self.exchanges: dict[str, _FakeExchange] = {}
        self.queue = queue
        self.queues: dict[str, _FakeQueue] = {}

    async def set_qos(self, **kwargs: Any) -> None:
        self.qos = kwargs

    async def declare_exchange(
        self,
        name: str,
        exchange_type: str,
        *,
        durable: bool,
    ) -> _FakeExchange:
        del exchange_type, durable
        exchange = self.exchanges.setdefault(name, _FakeExchange(name))
        return exchange

    async def declare_queue(
        self,
        name: str,
        *,
        durable: bool,
        arguments: dict[str, Any] | None = None,
    ) -> _FakeQueue:
        del durable
        if name not in self.queues:
            self.queues[name] = (
                self.queue
                if self.queue is not None and name == self.queue.name
                else _FakeQueue(name)
            )
        self.queues[name].arguments = arguments
        return self.queues[name]


class _FakeConnection:
    def __init__(self, channel: _FakeChannel) -> None:
        self.channel_value = channel
        self.is_closed = False
        self.channel_calls: list[dict[str, Any]] = []

    async def channel(self, **kwargs: Any) -> _FakeChannel:
        self.channel_calls.append(kwargs)
        self.channel_value.channel_kwargs = kwargs
        return self.channel_value

    async def close(self) -> None:
        self.is_closed = True
        self.channel_value.is_closed = True


@dataclass
class _FakeBroker:
    exchange_result: Any = True

    def __post_init__(self) -> None:
        self.connect_calls = 0
        self.connections: list[_FakeConnection] = []
        self.channel = _FakeChannel()
        self.channel.exchanges["agentos.tasks"] = _FakeExchange(
            "agentos.tasks",
            result=self.exchange_result,
        )

    async def connect_robust(self, _: str) -> _FakeConnection:
        self.connect_calls += 1
        connection = _FakeConnection(self.channel)
        self.connections.append(connection)
        return connection


def _install_aio_pika(monkeypatch: pytest.MonkeyPatch, broker: Any) -> types.ModuleType:
    module = types.ModuleType("aio_pika")
    module.connect_robust = broker.connect_robust
    module.ExchangeType = _FakeExchangeType
    module.DeliveryMode = _FakeDeliveryMode
    module.Message = _FakeMessage
    monkeypatch.setitem(sys.modules, "aio_pika", module)
    return module


def _task_message(*, retry_policy: RetryPolicy = RetryPolicy.RETRYABLE) -> TaskMessage:
    return TaskMessage(
        message_id="message-1",
        tenant_id="tenant-1",
        task_id="task-1",
        action=TaskAction.EXECUTE_TASK,
        payload={"session_id": "session-1"},
        idempotency_key="execute:task-1",
        retry_policy=retry_policy,
    )


class _FailingHandler:
    def __init__(self, events: list[str] | None = None) -> None:
        self.events = events if events is not None else []

    async def handle(self, _: TaskMessage) -> None:
        self.events.append("handle")
        raise RuntimeError("合成处理失败")


@pytest.mark.asyncio
async def test_producer_reuses_confirming_channel_and_uses_finite_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    _install_aio_pika(monkeypatch, broker)
    producer = RabbitMQProducer(
        "amqp://user:secret@broker.invalid/vhost",
        publish_timeout_seconds=0.25,
    )

    await asyncio.gather(
        producer.publish(topic="agentos.tasks.execute", payload=b"one", idempotency_key="key-1"),
        producer.publish(topic="agentos.tasks.execute", payload=b"two", idempotency_key="key-2"),
    )

    assert broker.connect_calls == 1
    assert (
        broker.connections[0].channel_calls
        == [{"publisher_confirms": True, "on_return_raises": True}] * 1
    )
    exchange = broker.channel.exchanges["agentos.tasks"]
    assert len(exchange.calls) == 2
    assert all(call["mandatory"] is True for call in exchange.calls)
    assert all(call["timeout"] == 0.25 for call in exchange.calls)

    await producer.shutdown()
    assert broker.connections[0].is_closed is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "result, expected_exception",
    [
        (False, RuntimeError),
        (_UnroutableError("原始异常不应进入日志"), _UnroutableError),
    ],
)
async def test_producer_releases_connection_on_negative_or_unroutable_publish(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    result: Any,
    expected_exception: type[BaseException],
) -> None:
    broker = _FakeBroker(exchange_result=result)
    _install_aio_pika(monkeypatch, broker)
    url = "amqp://user:secret@broker.invalid/vhost"
    producer = RabbitMQProducer(url, publish_timeout_seconds=0.5)

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(expected_exception):
            await producer.publish(
                topic="agentos.tasks.execute",
                payload=b"payload-secret",
                idempotency_key="key-secret",
            )

    assert broker.connections[0].is_closed is True
    assert producer._connection is None
    assert producer._channel is None
    assert producer._exchange is None
    assert url not in caplog.text
    assert "原始异常不应进入日志" not in caplog.text
    assert "payload-secret" not in caplog.text


@pytest.mark.asyncio
async def test_consumer_ack_follows_confirmed_retry_and_preserves_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    events: list[str] = []
    handler = _FailingHandler(events)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        handler,
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
        max_retries=3,
        publish_timeout_seconds=0.4,
    )
    exchange = _FakeExchange(result=True, events=events)
    message = _FakeMessage(
        _task_message().to_bytes(),
        headers={"idempotency_key": "execute:task-1", "x-agentos-retry-count": 1},
        message_id="message-1",
        events=events,
    )

    await consumer._dispatch(message, exchange, aio_pika)

    assert events == ["handle", "publish", "ack"]
    assert message.acks == 1
    assert message.nacks == []
    retry_message = exchange.calls[0]["message"]
    assert retry_message.message_id == "message-1"
    assert retry_message.headers["idempotency_key"] == "execute:task-1"
    assert retry_message.headers["x-agentos-retry-count"] == 2
    assert exchange.calls[0]["mandatory"] is True
    assert exchange.calls[0]["timeout"] == 0.4


@pytest.mark.asyncio
async def test_consumer_does_not_ack_when_retry_confirmation_is_negative(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _FailingHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
    )
    message = _FakeMessage(_task_message().to_bytes(), message_id="message-1")

    await consumer._dispatch(message, _FakeExchange(result=False), aio_pika)

    assert message.acks == 0
    assert message.nacks == [False]


@pytest.mark.asyncio
async def test_consumer_exhausted_retry_nacks_to_dlq_without_republish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _FailingHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
        max_retries=3,
    )
    message = _FakeMessage(
        _task_message().to_bytes(),
        headers={"x-agentos-retry-count": 3},
    )
    exchange = _FakeExchange()

    await consumer._dispatch(message, exchange, aio_pika)

    assert message.acks == 0
    assert message.nacks == [False]
    assert exchange.calls == []


@pytest.mark.asyncio
async def test_consumer_honors_non_retryable_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _FailingHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
    )
    message = _FakeMessage(
        _task_message(retry_policy=RetryPolicy.UNKNOWN_SIDE_EFFECT).to_bytes(),
    )
    exchange = _FakeExchange()

    await consumer._dispatch(message, exchange, aio_pika)

    assert message.nacks == [False]
    assert exchange.calls == []


@pytest.mark.asyncio
async def test_consumer_malformed_message_does_not_log_body_or_exception(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _FailingHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
    )
    body = b'{"secret_body":"do-not-log", "invalid": true}'
    message = _FakeMessage(body)

    with caplog.at_level(logging.DEBUG):
        await consumer._dispatch(message, _FakeExchange(), aio_pika)

    assert message.nacks == [False]
    assert body.decode() not in caplog.text
    assert "message_id" not in caplog.text


class _IdleIterator:
    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.exited = False

    async def __aenter__(self) -> _IdleIterator:
        self.entered.set()
        return self

    async def __aexit__(self, *_: Any) -> None:
        self.exited = True

    def __aiter__(self) -> _IdleIterator:
        return self

    async def __anext__(self) -> Any:
        await asyncio.Future()
        raise AssertionError("空闲迭代器不应自然返回")


@pytest.mark.asyncio
async def test_consumer_stop_wakes_idle_iterator_and_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    idle_iterator = _IdleIterator()
    queue = _FakeQueue("agentos.tasks.worker", iterator=idle_iterator)
    channel = _FakeChannel(queue)
    connection = _FakeConnection(channel)

    async def connect_robust(_: str) -> _FakeConnection:
        return connection

    broker = types.SimpleNamespace(connect_robust=connect_robust)
    _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _FailingHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
    )

    run_task = asyncio.create_task(consumer.run_forever())
    await asyncio.wait_for(idle_iterator.entered.wait(), timeout=1)
    consumer.stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert idle_iterator.exited is True
    assert connection.is_closed is True
    assert channel.channel_kwargs == {
        "publisher_confirms": True,
        "on_return_raises": True,
    }
    assert channel.queues["agentos.tasks.worker"].arguments == {
        "x-dead-letter-exchange": "agentos.tasks.worker.dlx",
        "x-dead-letter-routing-key": "agentos.tasks.worker.dlq",
    }


@pytest.mark.asyncio
async def test_event_index_consumer_stop_wakes_idle_iterator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    idle_iterator = _IdleIterator()
    queue = _FakeQueue("agentos.events.index.v1", iterator=idle_iterator)
    channel = _FakeChannel(queue)
    connection = _FakeConnection(channel)

    async def connect_robust(_: str) -> _FakeConnection:
        return connection

    broker = types.SimpleNamespace(connect_robust=connect_robust)
    _install_aio_pika(monkeypatch, broker)
    consumer = EventIndexConsumer(
        url="amqp://user:secret@broker.invalid/vhost",
        handler=_FailingHandler(),  # type: ignore[arg-type]
    )

    run_task = asyncio.create_task(consumer.run_forever())
    await asyncio.wait_for(idle_iterator.entered.wait(), timeout=1)
    consumer.stop()
    await asyncio.wait_for(run_task, timeout=1)

    assert idle_iterator.exited is True
    assert connection.is_closed is True
    assert channel.queues["agentos.events.index.v1"].arguments == {
        "x-dead-letter-exchange": "agentos.events.index.dlx",
        "x-dead-letter-routing-key": "agentos.events.index.dlq",
    }


@pytest.mark.asyncio
async def test_consumer_cancelled_handler_returns_message_to_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _CancelledHandler:
        async def handle(self, _: TaskMessage) -> None:
            raise asyncio.CancelledError

    broker = _FakeBroker()
    aio_pika = _install_aio_pika(monkeypatch, broker)
    consumer = RabbitMQConsumer(
        "amqp://user:secret@broker.invalid/vhost",
        _CancelledHandler(),
        "agentos.tasks",
        "agentos.tasks.worker",
        "agentos.tasks.execute",
    )
    message = _FakeMessage(_task_message().to_bytes())

    with pytest.raises(asyncio.CancelledError):
        await consumer._dispatch(message, _FakeExchange(), aio_pika)

    assert message.nacks == [True]
    assert message.acks == 0
