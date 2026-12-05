"""固定 Skill 同步队列消费者。

与 ``EventIndexConsumer`` 同一模式：处理失败时只按消息头中的计数执行
有限次显式重发；重发得到肯定确认后才确认原消息。超过次数的消息通过
RabbitMQ DLX 进入 `agentos.skills.sync.dlq`。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from agentos.application.ports.skill_sync_message import SkillSyncMessage
from agentos.worker.skill_sync_handler import SkillSyncHandler, SkillSyncPermanentError

LOGGER = logging.getLogger(__name__)

SKILL_SYNC_QUEUE_NAME = "agentos.skills.sync.v1"
SKILL_SYNC_ROUTING_KEY = "agentos.skills.sync"
SKILL_SYNC_DLX_NAME = "agentos.skills.sync.dlx"
SKILL_SYNC_DLQ_NAME = "agentos.skills.sync.dlq"
SKILL_SYNC_DLQ_ROUTING_KEY = "agentos.skills.sync.dlq"
_RETRY_HEADER = "x-agentos-skill-sync-retry"
_PREFETCH_COUNT = 1
_RECONNECT_DELAY_SECONDS = 5
_DEFAULT_MAX_RETRIES = 3


class SkillSyncConsumer:
    """消费 SkillSyncMessage，并在成功后确认消息。"""

    def __init__(
        self,
        *,
        url: str,
        handler: SkillSyncHandler,
        exchange_name: str = "agentos.tasks",
        queue_name: str = SKILL_SYNC_QUEUE_NAME,
        routing_key: str = SKILL_SYNC_ROUTING_KEY,
        max_retries: int = _DEFAULT_MAX_RETRIES,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空")
        if queue_name != SKILL_SYNC_QUEUE_NAME or routing_key != SKILL_SYNC_ROUTING_KEY:
            raise ValueError("Skill 同步消费者必须使用固定队列名和 routing key")
        if max_retries < 0:
            raise ValueError("Skill 同步最大重试次数不能为负数")
        self._url = url
        self._handler = handler
        self._exchange_name = exchange_name
        self._queue_name = queue_name
        self._routing_key = routing_key
        self._max_retries = max_retries
        self._stop_event = asyncio.Event()
        self._connection: Any = None

    async def run_forever(self) -> None:
        """持续消费并在 RabbitMQ 断线后重连。"""
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError("Skill 同步消费者需要 aio-pika，请安装 aio-pika>=9.0,<10") from exc

        while not self._stop_event.is_set():
            try:
                self._connection = await aio_pika.connect_robust(self._url)
                channel = await self._connection.channel(
                    publisher_confirms=True,
                    on_return_raises=True,
                )
                await channel.set_qos(prefetch_count=_PREFETCH_COUNT)
                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
                dlx = await channel.declare_exchange(
                    SKILL_SYNC_DLX_NAME,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )
                dlq = await channel.declare_queue(SKILL_SYNC_DLQ_NAME, durable=True)
                await dlq.bind(dlx, routing_key=SKILL_SYNC_DLQ_ROUTING_KEY)
                queue = await channel.declare_queue(
                    self._queue_name,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": SKILL_SYNC_DLX_NAME,
                        "x-dead-letter-routing-key": SKILL_SYNC_DLQ_ROUTING_KEY,
                    },
                )
                await queue.bind(exchange, routing_key=self._routing_key)

                LOGGER.info(
                    "Skill 同步消费者已就绪",
                    extra={"queue": self._queue_name, "routing_key": self._routing_key},
                )
                async with queue.iterator() as queue_iter:
                    await self._consume(queue_iter, exchange, aio_pika)
            except asyncio.CancelledError:
                break
            except Exception:
                if not self._stop_event.is_set():
                    LOGGER.warning("Skill 同步消费者连接异常，将在有限延迟后重试")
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

        LOGGER.info("Skill 同步消费者已停止")

    async def _consume(self, queue_iter: Any, exchange: Any, aio_pika: Any) -> None:
        """同时等待消息和停止信号，使空闲迭代器也能及时退出。"""
        while not self._stop_event.is_set():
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
                await self._dispatch(message, exchange, aio_pika)
            finally:
                for task in (next_task, stop_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(next_task, stop_task, return_exceptions=True)

    async def _dispatch(self, message: Any, exchange: Any, aio_pika: Any) -> None:
        try:
            sync_message = SkillSyncMessage.from_bytes(message.body)
        except Exception:
            LOGGER.warning("Skill 同步消息格式无效，转入 DLQ")
            await message.nack(requeue=False)
            return

        try:
            await self._handler.handle(sync_message)
        except SkillSyncPermanentError as exc:
            LOGGER.error(
                "Skill 同步消息不可重试，转入 DLQ",
                extra={
                    "skill_name": sync_message.skill_name,
                    "version": sync_message.version,
                    "reason": str(exc),
                },
            )
            await message.nack(requeue=False)
            return
        except asyncio.CancelledError:
            await message.nack(requeue=True)
            raise
        except Exception:
            retry_count = self._retry_count(message)
            if retry_count >= self._max_retries:
                LOGGER.error(
                    "Skill 同步重试次数已耗尽，转入 DLQ",
                    extra={
                        "skill_name": sync_message.skill_name,
                        "target_tenant_id": sync_message.target_tenant_id,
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
                    raise RuntimeError("Skill 同步重发未收到肯定确认")
                if type(confirmation).__name__ in {"Nack", "Reject"}:
                    raise RuntimeError("Skill 同步重发收到否定确认")
            except asyncio.CancelledError:
                await message.nack(requeue=True)
                raise
            except Exception:
                LOGGER.error("Skill 同步重发未获得确认，原消息重新入队")
                await message.nack(requeue=True)
                return
            # 新消息得到肯定确认后才确认旧消息，避免同步事件丢失。
            await message.ack()
            LOGGER.warning(
                "Skill 同步失败，已确认有限重试消息",
                extra={
                    "skill_name": sync_message.skill_name,
                    "retry_count": retry_count + 1,
                },
            )
            return

        await message.ack()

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
