"""RabbitMQ 任务消费者。

消费者使用 caller 提供的固定队列名，并为该队列声明独立的 DLX/DLQ。处理失败时只
按消息头中的计数执行有限次显式重发；重发得到肯定确认后才确认原消息。
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing import Protocol

    from agentos.worker.handlers import TaskHandler


class _MessageHandler(Protocol):
    """消费者 handler 的最小结构协议：TaskHandler 与 ExecutionHandler 均满足。

    解码器由构造参数注入——不同队列承载不同消息协议（TaskMessage /
    ExecutionMessage），确认/重试/DLQ 策略共用同一套封装。
    """

    async def handle(self, message: Any) -> None: ...


LOGGER = logging.getLogger(__name__)

_RECONNECT_DELAY_SECONDS = 5
_DEFAULT_MAX_RETRIES = 3
_DEFAULT_PUBLISH_TIMEOUT_SECONDS = 10.0
_DEFAULT_CONCURRENCY = 1
_DRAIN_TIMEOUT_SECONDS = 30.0
_RETRY_HEADER = "x-agentos-retry-count"


class RabbitMQConsumer:
    """消费 TaskMessage，并将不可处理消息路由到 DLQ。"""

    def __init__(
        self,
        url: str,
        handler: TaskHandler | _MessageHandler,
        exchange_name: str,
        queue_name: str,
        routing_key: str,
        max_retries: int = _DEFAULT_MAX_RETRIES,
        publish_timeout_seconds: float = _DEFAULT_PUBLISH_TIMEOUT_SECONDS,
        concurrency: int = _DEFAULT_CONCURRENCY,
        message_decoder: Any = None,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空")
        if not exchange_name:
            raise ValueError("RabbitMQ 交换机名称不能为空")
        if not queue_name:
            raise ValueError("RabbitMQ 队列名称不能为空，必须由 caller 显式提供")
        if not routing_key:
            raise ValueError("RabbitMQ routing key 不能为空")
        if max_retries < 0:
            raise ValueError("RabbitMQ 最大重试次数不能为负数")
        if not math.isfinite(publish_timeout_seconds) or publish_timeout_seconds <= 0:
            raise ValueError("RabbitMQ 发布超时必须是有限的正数")
        if concurrency < 1:
            raise ValueError("RabbitMQ 并发数必须是正整数")

        self._url = url
        self._handler = handler
        self._exchange_name = exchange_name
        self._queue_name = queue_name
        self._routing_key = routing_key
        self._max_retries = max_retries
        self._publish_timeout_seconds = publish_timeout_seconds
        self._concurrency = concurrency
        # 消息解码器：缺省 TaskMessage（既有行为）；Execution 队列注入
        # ExecutionMessage.from_bytes。解码失败统一走 DLQ。
        from agentos.worker.message import TaskMessage

        self._decode = message_decoder or TaskMessage.from_bytes
        self._inflight: set[asyncio.Task[None]] = set()
        self._dlx_name = f"{queue_name}.dlx"
        self._dlq_name = f"{queue_name}.dlq"
        self._dlq_routing_key = self._dlq_name
        self._stop_event = asyncio.Event()
        self._connection: Any = None

    async def run_forever(self) -> None:
        """持续消费并在连接异常后重连，直到收到停止信号。"""
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError("aio-pika 未安装，RabbitMQ 消费者需要队列可选依赖") from exc

        LOGGER.info(
            "RabbitMQ 消费者启动",
            extra={
                "exchange": self._exchange_name,
                "queue": self._queue_name,
                "concurrency": self._concurrency,
                "prefetch_count": self._concurrency,
            },
        )

        while not self._stop_event.is_set():
            try:
                self._connection = await aio_pika.connect_robust(self._url)
                channel = await self._connection.channel(
                    publisher_confirms=True,
                    on_return_raises=True,
                )
                await channel.set_qos(prefetch_count=self._concurrency)

                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
                dlx = await channel.declare_exchange(
                    self._dlx_name,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )
                dlq = await channel.declare_queue(self._dlq_name, durable=True)
                await dlq.bind(dlx, routing_key=self._dlq_routing_key)
                queue = await channel.declare_queue(
                    self._queue_name,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": self._dlx_name,
                        "x-dead-letter-routing-key": self._dlq_routing_key,
                    },
                )
                await queue.bind(exchange, routing_key=self._routing_key)

                LOGGER.info("RabbitMQ 消费者已就绪", extra={"queue": self._queue_name})
                async with queue.iterator() as queue_iter:
                    await self._consume(queue_iter, exchange, aio_pika)
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._stop_event.is_set():
                    LOGGER.warning("RabbitMQ 消费循环异常，将在有限延迟后重试")
                    await self._wait_before_reconnect()
            finally:
                connection = self._connection
                self._connection = None
                await self._close_connection(connection)

        LOGGER.info("RabbitMQ 消费者已停止", extra={"queue": self._queue_name})

    async def _consume(self, queue_iter: Any, exchange: Any, aio_pika: Any) -> None:
        """消费消息并在当前事件循环内有界并发执行。"""
        try:
            while not self._stop_event.is_set():
                if not await self._wait_for_slot():
                    return
                next_task = asyncio.create_task(anext(queue_iter))
                stop_task = asyncio.create_task(self._stop_event.wait())
                message: Any = None
                try:
                    done, _ = await asyncio.wait(
                        (next_task, stop_task),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if stop_task in done:
                        if next_task in done:
                            try:
                                message = next_task.result()
                            except StopAsyncIteration:
                                message = None
                        if message is not None:
                            await message.nack(requeue=True)
                        return

                    try:
                        message = next_task.result()
                    except StopAsyncIteration:
                        return

                    if self._stop_event.is_set():
                        await message.nack(requeue=True)
                        return

                    dispatch_task = asyncio.create_task(
                        self._dispatch(message, exchange, aio_pika),
                        name=f"rabbitmq-dispatch:{self._queue_name}",
                    )
                    self._inflight.add(dispatch_task)
                finally:
                    for task in (next_task, stop_task):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(next_task, stop_task, return_exceptions=True)
        finally:
            await self._drain_inflight()

    async def _wait_for_slot(self) -> bool:
        """等待一个在途消息完成，或在停止时退出接收循环。"""
        while len(self._inflight) >= self._concurrency:
            stop_task = asyncio.create_task(self._stop_event.wait())
            try:
                done, _ = await asyncio.wait(
                    (*self._inflight, stop_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stop_task in done:
                    return False
                self._inflight.difference_update(done)
                for task in done:
                    if not task.cancelled():
                        exception = task.exception()
                        if exception is not None:
                            LOGGER.error("RabbitMQ 消息处理协程异常", exc_info=exception)
            finally:
                if not stop_task.done():
                    stop_task.cancel()
                await asyncio.gather(stop_task, return_exceptions=True)
        return True

    async def _drain_inflight(self) -> None:
        """停止消费时等待在途消息完成，超时后取消并让消息重新入队。"""
        if not self._inflight:
            return
        pending = set(self._inflight)
        try:
            await asyncio.wait_for(
                asyncio.gather(*pending, return_exceptions=True),
                timeout=_DRAIN_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            for task in pending:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        finally:
            self._inflight.difference_update(pending)

    async def _dispatch(self, message: Any, exchange: Any, aio_pika: Any) -> None:
        """解析一条消息，并按处理结果确认、有限重发或转入 DLQ。"""
        from agentos.worker.message import RetryPolicy

        try:
            task_msg = self._decode(message.body)
        except Exception:
            LOGGER.warning("RabbitMQ 消息格式无效，已转入死信队列")
            await message.nack(requeue=False)
            return

        try:
            await self._handler.handle(task_msg)
        except asyncio.CancelledError:
            await message.nack(requeue=True)
            raise
        except Exception:
            if task_msg.retry_policy != RetryPolicy.RETRYABLE:
                LOGGER.error(
                    "RabbitMQ 消息策略禁止重试，已转入死信队列",
                    extra={"task_id": task_msg.task_id, "action": task_msg.action.value},
                )
                await message.nack(requeue=False)
                return

            retry_count = self._retry_count(message)
            if retry_count >= self._max_retries:
                LOGGER.error(
                    "RabbitMQ 消息重试次数已耗尽，已转入死信队列",
                    extra={
                        "task_id": task_msg.task_id,
                        "action": task_msg.action.value,
                        "retry_count": retry_count,
                    },
                )
                await message.nack(requeue=False)
                return

            headers = dict(getattr(message, "headers", None) or {})
            headers[_RETRY_HEADER] = retry_count + 1
            headers.setdefault("idempotency_key", task_msg.idempotency_key)
            retry_message = aio_pika.Message(
                body=message.body,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=headers,
                content_type=getattr(message, "content_type", None) or "application/json",
                message_id=getattr(message, "message_id", None) or task_msg.message_id,
            )
            try:
                confirmation = await exchange.publish(
                    retry_message,
                    routing_key=self._routing_key,
                    mandatory=True,
                    timeout=self._publish_timeout_seconds,
                )
                self._require_positive_confirmation(confirmation)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.error(
                    "RabbitMQ 重发未获得肯定确认，已转入死信队列",
                    extra={"task_id": task_msg.task_id, "retry_count": retry_count + 1},
                )
                await message.nack(requeue=False)
                return
            # 只有重发得到肯定确认后，才确认仍在原队列中的消息。
            await message.ack()
            LOGGER.warning(
                "RabbitMQ 消息处理失败，已完成有限重发",
                extra={
                    "task_id": task_msg.task_id,
                    "action": task_msg.action.value,
                    "retry_count": retry_count + 1,
                },
            )
            return

        await message.ack()

    async def _wait_before_reconnect(self) -> None:
        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=_RECONNECT_DELAY_SECONDS,
            )
        except TimeoutError:
            return

    async def _close_connection(self, connection: Any) -> None:
        if connection is None or self._is_closed(connection):
            return
        try:
            await connection.close()
        except Exception:
            LOGGER.warning("RabbitMQ 消费者连接关闭失败")

    @staticmethod
    def _retry_count(message: Any) -> int:
        value = (getattr(message, "headers", None) or {}).get(_RETRY_HEADER, 0)
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return 0

    @staticmethod
    def _is_closed(resource: Any) -> bool:
        value = getattr(resource, "is_closed", False)
        return bool(value() if callable(value) else value)

    @staticmethod
    def _require_positive_confirmation(confirmation: Any) -> None:
        """拒绝无确认或否定确认，避免确认原消息后造成消息丢失。"""
        if confirmation is None or confirmation is False:
            raise RuntimeError("RabbitMQ 重发未收到肯定确认")
        if type(confirmation).__name__ in {"Nack", "Reject"}:
            raise RuntimeError("RabbitMQ 重发收到否定确认")

    def stop(self) -> None:
        """停止接收新消息，并唤醒等待中的队列迭代器。"""
        self._stop_event.set()
