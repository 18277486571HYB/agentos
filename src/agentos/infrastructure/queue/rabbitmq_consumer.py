"""RabbitMQConsumer: consumes TaskMessage from a RabbitMQ queue and dispatches to TaskHandler.

Rules:
- Uses aio-pika RobustConnection; auto-reconnects on broker restarts without extra retry logic.
- prefetch_count=1: at-most-one in-flight message per worker process, prevents head-of-line blocking.
- Messages are ack'd after successful handle(); nack'd with requeue=False for parse errors and
  non-retryable actions so they go to the dead-letter queue rather than loop forever.
- Graceful shutdown: sets stop_event, then nacks the current message back for requeue so another
  worker can pick it up.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agentos.worker.handlers import TaskHandler

LOGGER = logging.getLogger(__name__)

_PREFETCH_COUNT = 1
_RECONNECT_DELAY_SECONDS = 5


class RabbitMQConsumer:
    """Consume TaskMessages from a durable RabbitMQ queue and hand them to TaskHandler.

    One consumer per worker process.  The queue is declared durable and bound to the
    topic exchange so messages survive broker restarts.
    """

    def __init__(
        self,
        url: str,
        handler: TaskHandler,
        exchange_name: str,
        queue_name: str,
        routing_key: str,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL cannot be empty")
        self._url = url
        self._handler = handler
        self._exchange_name = exchange_name
        self._queue_name = queue_name
        self._routing_key = routing_key
        self._stop_event: asyncio.Event = asyncio.Event()
        self._connection: Any = None

    async def run_forever(self) -> None:
        """Start consuming; reconnects on transient failures until stop() is called."""
        try:
            import aio_pika  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "aio-pika is required for RabbitMQConsumer: "
                "uv add 'aio-pika>=9.0,<10'"
            ) from exc

        LOGGER.info(
            "RabbitMQ consumer starting",
            extra={"exchange": self._exchange_name, "queue": self._queue_name},
        )

        while not self._stop_event.is_set():
            try:
                self._connection = await aio_pika.connect_robust(self._url)
                channel = await self._connection.channel()
                await channel.set_qos(prefetch_count=_PREFETCH_COUNT)

                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
                queue = await channel.declare_queue(
                    self._queue_name,
                    durable=True,
                )
                await queue.bind(exchange, routing_key=self._routing_key)

                LOGGER.info(
                    "RabbitMQ consumer ready, waiting for messages",
                    extra={"queue": self._queue_name},
                )

                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        if self._stop_event.is_set():
                            # Return the message so another worker picks it up
                            await message.nack(requeue=True)
                            break
                        await self._dispatch(message)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                LOGGER.warning(
                    "RabbitMQ consumer connection lost, retrying in %ds: %s",
                    _RECONNECT_DELAY_SECONDS,
                    exc,
                )
                await asyncio.sleep(_RECONNECT_DELAY_SECONDS)
            finally:
                if self._connection is not None and not self._connection.is_closed:
                    await self._connection.close()
                self._connection = None

        LOGGER.info("RabbitMQ consumer stopped")

    async def _dispatch(self, message: Any) -> None:
        """Parse one message and dispatch to handler; ack or nack based on outcome."""
        from agentos.worker.message import RetryPolicy, TaskMessage

        try:
            task_msg = TaskMessage.from_bytes(message.body)
        except Exception as exc:
            LOGGER.warning(
                "Unparseable TaskMessage discarded: %s (body prefix: %r)",
                exc,
                message.body[:120],
            )
            # Malformed message — send to DLQ, never requeue
            await message.nack(requeue=False)
            return

        try:
            await self._handler.handle(task_msg)
            await message.ack()
        except Exception as exc:
            LOGGER.exception(
                "TaskHandler raised unexpected error; nacking message",
                extra={"task_id": task_msg.task_id, "action": task_msg.action},
            )
            # Handler already persisted FAILED state; only requeue if explicitly retryable
            requeue = task_msg.retry_policy == RetryPolicy.RETRYABLE
            await message.nack(requeue=requeue)

    def stop(self) -> None:
        """Signal the consumer to stop after finishing the current message."""
        self._stop_event.set()
