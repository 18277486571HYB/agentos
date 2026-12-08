"""固定事件索引队列消费者。

索引失败时只进行有限次显式重投；超过次数的消息通过 RabbitMQ DLX 进入
`agentos.events.index.dlq`。原消息仅在索引成功或重试消息已经持久化发布后 ACK，
避免在 ES 故障期间静默丢失消息。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from agentos.worker.event_index_handler import EventIndexHandler, EventIndexPermanentError
from agentos.worker.event_index_message import EventIndexMessage

LOGGER = logging.getLogger(__name__)

INDEX_QUEUE_NAME = "agentos.events.index.v1"
INDEX_ROUTING_KEY = "agentos.events.index"
INDEX_DLX_NAME = "agentos.events.index.dlx"
INDEX_DLQ_NAME = "agentos.events.index.dlq"
INDEX_DLQ_ROUTING_KEY = "agentos.events.index.dlq"
_RETRY_HEADER = "x-agentos-index-retry"
_DEFAULT_CONCURRENCY = 16
_DEFAULT_BATCH_SIZE = 16
_DEFAULT_BATCH_FLUSH_MS = 100
_RECONNECT_DELAY_SECONDS = 5
_DEFAULT_MAX_RETRIES = 3


class EventIndexConsumer:
    """并发微批消费 EventIndexMessage，并在成功后确认消息。"""

    def __init__(
        self,
        *,
        url: str,
        handler: EventIndexHandler,
        exchange_name: str = "agentos.tasks",
        queue_name: str = INDEX_QUEUE_NAME,
        routing_key: str = INDEX_ROUTING_KEY,
        max_retries: int = _DEFAULT_MAX_RETRIES,
        concurrency: int = _DEFAULT_CONCURRENCY,
        batch_size: int = _DEFAULT_BATCH_SIZE,
        batch_flush_ms: int = _DEFAULT_BATCH_FLUSH_MS,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空")
        if queue_name != INDEX_QUEUE_NAME or routing_key != INDEX_ROUTING_KEY:
            raise ValueError("事件索引消费者必须使用固定队列名和 routing key")
        if max_retries < 0:
            raise ValueError("事件索引最大重试次数不能为负数")
        if concurrency < 1:
            raise ValueError("事件索引并发度必须 >= 1")
        if batch_size < 1:
            raise ValueError("事件索引微批大小必须 >= 1")
        if batch_flush_ms < 1:
            raise ValueError("事件索引微批等待时间必须 >= 1ms")
        self._url = url
        self._handler = handler
        self._exchange_name = exchange_name
        self._queue_name = queue_name
        self._routing_key = routing_key
        self._max_retries = max_retries
        self._concurrency = concurrency
        self._batch_size = batch_size
        self._batch_flush_seconds = batch_flush_ms / 1000.0
        self._stop_event = asyncio.Event()
        self._connection: Any = None
        self._inflight: set[asyncio.Task[None]] = set()

    async def run_forever(self) -> None:
        """持续消费并在 RabbitMQ 断线后重连。"""
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError("事件索引消费者需要 aio-pika，请安装 aio-pika>=9.0,<10") from exc

        while not self._stop_event.is_set():
            try:
                self._connection = await aio_pika.connect_robust(self._url)
                channel = await self._connection.channel(
                    publisher_confirms=True,
                    on_return_raises=True,
                )
                prefetch = max(self._concurrency, self._batch_size * 2)
                await channel.set_qos(prefetch_count=prefetch)
                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
                dlx = await channel.declare_exchange(
                    INDEX_DLX_NAME,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )
                dlq = await channel.declare_queue(INDEX_DLQ_NAME, durable=True)
                await dlq.bind(dlx, routing_key=INDEX_DLQ_ROUTING_KEY)
                queue = await channel.declare_queue(
                    self._queue_name,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": INDEX_DLX_NAME,
                        "x-dead-letter-routing-key": INDEX_DLQ_ROUTING_KEY,
                    },
                )
                await queue.bind(exchange, routing_key=self._routing_key)

                LOGGER.info(
                    "事件索引消费者已就绪",
                    extra={"queue": self._queue_name, "routing_key": self._routing_key},
                )
                async with queue.iterator() as queue_iter:
                    await self._consume(queue_iter, exchange, aio_pika)
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._stop_event.is_set():
                    LOGGER.warning("事件索引消费者连接异常，将在有限延迟后重试")
                    try:
                        await asyncio.wait_for(
                            self._stop_event.wait(),
                            timeout=_RECONNECT_DELAY_SECONDS,
                        )
                    except TimeoutError:
                        pass
            finally:
                if self._connection is not None and not self._connection.is_closed:
                    await self._connection.close()
                self._connection = None

        LOGGER.info("事件索引消费者已停止")

    async def _next_message(
        self, queue_iter: Any, *, wait_seconds: float | None = None
    ) -> tuple[Any | None, bool]:
        """读取下一条消息；返回 (消息, 是否应终止消费循环)。"""
        next_task = asyncio.create_task(anext(queue_iter))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                (next_task, stop_task),
                timeout=wait_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                return None, False
            if stop_task in done:
                if next_task in done:
                    try:
                        msg = next_task.result()
                    except StopAsyncIteration:
                        msg = None
                    if msg is not None:
                        await msg.nack(requeue=True)
                return None, True
            try:
                msg = next_task.result()
            except StopAsyncIteration:
                return None, True
            if self._stop_event.is_set():
                await msg.nack(requeue=True)
                return None, True
            return msg, False
        finally:
            for task in (next_task, stop_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(next_task, stop_task, return_exceptions=True)

    async def _consume(self, queue_iter: Any, exchange: Any, aio_pika: Any) -> None:
        """攒微批并按信号量并发派发；停机时等待在途任务全部完成再退出。"""
        semaphore = asyncio.Semaphore(self._concurrency)
        loop = asyncio.get_running_loop()
        try:
            while not self._stop_event.is_set():
                first, should_stop = await self._next_message(queue_iter)
                if should_stop or first is None:
                    break
                batch: list[Any] = [first]
                if self._batch_size > 1:
                    deadline = loop.time() + self._batch_flush_seconds
                    while len(batch) < self._batch_size and not self._stop_event.is_set():
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            break
                        nxt, stop_now = await self._next_message(queue_iter, wait_seconds=remaining)
                        if stop_now:
                            for pending in batch:
                                await pending.nack(requeue=True)
                            return
                        if nxt is None:
                            break
                        batch.append(nxt)

                await semaphore.acquire()
                task = asyncio.create_task(
                    self._run_batch(batch, exchange, aio_pika, semaphore),
                    name="event-index-batch",
                )
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)
        finally:
            if self._inflight:
                await asyncio.gather(*list(self._inflight), return_exceptions=True)

    async def _run_batch(
        self,
        raw_messages: list[Any],
        exchange: Any,
        aio_pika: Any,
        semaphore: asyncio.Semaphore,
    ) -> None:
        try:
            await self._dispatch_batch(raw_messages, exchange, aio_pika)
        finally:
            semaphore.release()

    async def _dispatch_batch(
        self,
        raw_messages: list[Any],
        exchange: Any,
        aio_pika: Any,
    ) -> None:
        if len(raw_messages) == 1 or not hasattr(self._handler, "handle_batch"):
            for raw in raw_messages:
                await self._dispatch(raw, exchange, aio_pika)
            return

        valid_raw: list[Any] = []
        valid_parsed: list[EventIndexMessage] = []
        has_retry = False
        for raw in raw_messages:
            try:
                parsed = EventIndexMessage.from_bytes(raw.body)
            except Exception:
                LOGGER.warning("事件索引消息格式无效，转入 DLQ")
                await raw.nack(requeue=False)
                continue
            if self._retry_count(raw) > 0:
                has_retry = True
            valid_raw.append(raw)
            valid_parsed.append(parsed)

        if not valid_parsed:
            return

        try:
            succeeded, failed = await self._handler.handle_batch(
                valid_parsed, delete_existing=has_retry
            )
        except asyncio.CancelledError:
            for raw in valid_raw:
                await raw.nack(requeue=True)
            raise

        for idx in succeeded:
            await valid_raw[idx].ack()
        for idx, exc in failed.items():
            await self._handle_failure(valid_raw[idx], valid_parsed[idx], exc, exchange, aio_pika)

    async def _dispatch(self, message: Any, exchange: Any, aio_pika: Any) -> None:
        try:
            index_message = EventIndexMessage.from_bytes(message.body)
        except Exception:
            LOGGER.warning("事件索引消息格式无效，转入 DLQ")
            await message.nack(requeue=False)
            return

        try:
            delete_existing = self._retry_count(message) > 0
            if delete_existing and isinstance(self._handler, EventIndexHandler):
                await self._handler.handle(index_message, delete_existing=True)
            else:
                await self._handler.handle(index_message)
        except asyncio.CancelledError:
            await message.nack(requeue=True)
            raise
        except Exception as exc:
            await self._handle_failure(message, index_message, exc, exchange, aio_pika)
            return

        await message.ack()

    async def _handle_failure(
        self,
        message: Any,
        index_message: EventIndexMessage,
        exc: Exception,
        exchange: Any,
        aio_pika: Any,
    ) -> None:
        if isinstance(exc, EventIndexPermanentError):
            LOGGER.error(
                "事件索引消息不可重试，转入 DLQ",
                extra={"event_id": str(index_message.event_id)},
            )
            await message.nack(requeue=False)
            return

        retry_count = self._retry_count(message)
        if retry_count >= self._max_retries:
            LOGGER.error(
                "事件索引重试次数已耗尽，转入 DLQ",
                extra={
                    "event_id": str(index_message.event_id),
                    "retry_count": retry_count,
                },
            )
            await message.nack(requeue=False)
            return

        try:
            headers = dict(message.headers or {})
            headers[_RETRY_HEADER] = retry_count + 1
            retry_message = aio_pika.Message(
                body=message.body,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=headers,
                content_type="application/json",
            )
            confirmation = await exchange.publish(
                retry_message,
                routing_key=self._routing_key,
                mandatory=True,
                timeout=10.0,
            )
            if confirmation is None or confirmation is False:
                raise RuntimeError("事件索引重发未收到肯定确认")
            if type(confirmation).__name__ in {"Nack", "Reject"}:
                raise RuntimeError("事件索引重发收到否定确认")
        except asyncio.CancelledError:
            await message.nack(requeue=True)
            raise
        except Exception:
            LOGGER.error("事件索引重发未获得确认，原消息重新入队")
            await message.nack(requeue=True)
            return
        # 新消息得到肯定确认后才确认旧消息，避免索引事件丢失。
        await message.ack()
        LOGGER.warning(
            "事件索引失败，已确认有限重试消息",
            extra={"event_id": str(index_message.event_id), "retry_count": retry_count + 1},
        )

    @staticmethod
    def _retry_count(message: Any) -> int:
        value = (message.headers or {}).get(_RETRY_HEADER, 0)
        try:
            return max(0, int(value))
        except (TypeError, ValueError):
            return 0

    def stop(self) -> None:
        """停止接收新消息，并让当前迭代安全退出。"""
        self._stop_event.set()
