from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest


async def _topology(connection: Any, aio_pika: Any) -> tuple[Any, Any, Any, Any, Any]:
    suffix = uuid.uuid4().hex
    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
    topic = await channel.declare_exchange(
        f"agentos.integration.{suffix}",
        aio_pika.ExchangeType.TOPIC,
        durable=True,
        auto_delete=False,
    )
    dlx = await channel.declare_exchange(
        f"agentos.integration.{suffix}.dlx",
        aio_pika.ExchangeType.DIRECT,
        durable=True,
        auto_delete=False,
    )
    dlq = await channel.declare_queue(
        f"agentos.integration.{suffix}.dlq", durable=True, auto_delete=False
    )
    await dlq.bind(dlx, routing_key="dead")
    queue = await channel.declare_queue(
        f"agentos.integration.{suffix}.queue",
        durable=True,
        auto_delete=False,
        arguments={
            "x-dead-letter-exchange": dlx.name,
            "x-dead-letter-routing-key": "dead",
        },
    )
    await queue.bind(topic, routing_key="events")
    return channel, topic, dlx, queue, dlq


async def _delete_topology(channel: Any, topic: Any, dlx: Any, queue: Any, dlq: Any) -> None:
    for resource in (queue, dlq):
        await resource.delete(if_unused=False, if_empty=False)
    for exchange in (topic, dlx):
        await exchange.delete(if_unused=False)


async def _get_message(queue: Any, *, wait_seconds: float = 3.0) -> Any:
    deadline = asyncio.get_running_loop().time() + wait_seconds
    while True:
        message = await queue.get(timeout=0.5, fail=False)
        if message is not None:
            return message
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("RabbitMQ 测试消息在截止时间内未到达")
        await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_publisher_confirm_and_mandatory_unroutable(
    rabbit_connection: tuple[Any, Any],
) -> None:
    connection, aio_pika = rabbit_connection
    channel, topic, dlx, queue, dlq = await _topology(connection, aio_pika)
    unroutable = None
    empty_exchange = None
    try:
        confirmation = await topic.publish(
            aio_pika.Message(body=b"synthetic-confirmed"),
            routing_key="events",
            mandatory=True,
        )
        assert confirmation is not None
        assert confirmation is not False
        message = await _get_message(queue)
        assert message.body == b"synthetic-confirmed"
        await message.ack()

        unroutable = await connection.channel(publisher_confirms=True, on_return_raises=True)
        empty_exchange = await unroutable.declare_exchange(
            f"agentos.integration.empty.{uuid.uuid4().hex}",
            aio_pika.ExchangeType.TOPIC,
            durable=True,
            auto_delete=False,
        )
        delivery_error = getattr(aio_pika.exceptions, "DeliveryError", Exception)
        with pytest.raises(delivery_error):
            await empty_exchange.publish(
                aio_pika.Message(body=b"synthetic-unroutable"),
                routing_key="missing",
                mandatory=True,
            )
    finally:
        if empty_exchange is not None:
            await empty_exchange.delete(if_unused=False)
        if unroutable is not None:
            await unroutable.close()
        await _delete_topology(channel, topic, dlx, queue, dlq)
        await channel.close()


@pytest.mark.asyncio
async def test_malformed_message_is_dead_lettered(rabbit_connection: tuple[Any, Any]) -> None:
    connection, aio_pika = rabbit_connection
    channel, topic, dlx, queue, dlq = await _topology(connection, aio_pika)
    try:
        await topic.publish(
            aio_pika.Message(body=b"not-an-agentos-message"),
            routing_key="events",
            mandatory=True,
        )
        message = await _get_message(queue)
        await message.nack(requeue=False)

        dead_letter = await _get_message(dlq)
        assert dead_letter.body == b"not-an-agentos-message"
        await dead_letter.ack()
    finally:
        await _delete_topology(channel, topic, dlx, queue, dlq)
        await channel.close()


@pytest.mark.asyncio
async def test_two_consumers_compete_for_one_queue(rabbit_connection: tuple[Any, Any]) -> None:
    connection, aio_pika = rabbit_connection
    setup_channel, topic, dlx, queue, dlq = await _topology(connection, aio_pika)
    queue_name = queue.name
    exchange_name = topic.name

    received = 0
    received_lock = asyncio.Lock()
    done = asyncio.Event()
    ready = [asyncio.Event(), asyncio.Event()]

    async def consume(index: int) -> None:
        nonlocal received
        channel = await connection.channel()
        exchange = await channel.declare_exchange(
            exchange_name,
            aio_pika.ExchangeType.TOPIC,
            durable=True,
            auto_delete=False,
        )
        consumer_queue = await channel.declare_queue(
            queue_name,
            durable=True,
            auto_delete=False,
            arguments={
                "x-dead-letter-exchange": dlx.name,
                "x-dead-letter-routing-key": "dead",
            },
        )
        await consumer_queue.bind(exchange, routing_key="events")
        ready[index].set()
        try:
            async with consumer_queue.iterator() as iterator:
                async for message in iterator:
                    await message.ack()
                    async with received_lock:
                        received += 1
                        if received >= 8:
                            done.set()
        finally:
            await channel.close()

    consumers = [asyncio.create_task(consume(0)), asyncio.create_task(consume(1))]
    publisher = None
    try:
        await asyncio.gather(*(event.wait() for event in ready))
        publisher = await connection.channel(publisher_confirms=True, on_return_raises=True)
        exchange = await publisher.declare_exchange(
            exchange_name,
            aio_pika.ExchangeType.TOPIC,
            durable=True,
            auto_delete=False,
        )
        for index in range(8):
            await exchange.publish(
                aio_pika.Message(body=f"synthetic-{index}".encode()),
                routing_key="events",
                mandatory=True,
            )

        await asyncio.wait_for(done.wait(), timeout=3)
        assert received == 8
    finally:
        for task in consumers:
            task.cancel()
        await asyncio.gather(*consumers, return_exceptions=True)
        if publisher is not None:
            await publisher.close()
        await _delete_topology(setup_channel, topic, dlx, queue, dlq)
        await setup_channel.close()


@pytest.mark.asyncio
async def test_redeclaring_queue_with_new_dlx_arguments_is_rejected(
    rabbit_connection: tuple[Any, Any],
) -> None:
    connection, aio_pika = rabbit_connection
    channel = await connection.channel()
    queue_name = f"agentos.integration.migration.{uuid.uuid4().hex}"
    try:
        await channel.declare_queue(queue_name, durable=True, auto_delete=False)

        precondition_error = getattr(aio_pika.exceptions, "ChannelPreconditionFailed", Exception)
        with pytest.raises(precondition_error):
            await channel.declare_queue(
                queue_name,
                durable=True,
                auto_delete=False,
                arguments={"x-dead-letter-exchange": "agentos.integration.new-dlx"},
            )
    finally:
        if not channel.is_closed:
            await channel.close()
        cleanup_channel = await connection.channel()
        try:
            cleanup_queue = await cleanup_channel.declare_queue(
                queue_name, durable=True, auto_delete=False
            )
            await cleanup_queue.delete(if_unused=False, if_empty=False)
        finally:
            await cleanup_channel.close()
