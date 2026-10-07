"""RabbitMQ 生产者。

生产者只复用一个连接、通道和交换机；发布使用 publisher confirms，只有收到肯定确认
才向调用方返回成功。日志只记录拓扑标识，不记录连接地址、异常原文或消息正文。
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import Any

LOGGER = logging.getLogger(__name__)

_DEFAULT_EXCHANGE = "agentos.tasks"
_DEFAULT_PUBLISH_TIMEOUT_SECONDS = 10.0


class RabbitMQProducer:
    """基于 aio-pika 的可靠消息生产者。"""

    def __init__(
        self,
        url: str,
        exchange_name: str = _DEFAULT_EXCHANGE,
        publish_timeout_seconds: float = _DEFAULT_PUBLISH_TIMEOUT_SECONDS,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空，请通过 AGENTOS_RABBITMQ_URL 配置")
        if not exchange_name:
            raise ValueError("RabbitMQ 交换机名称不能为空")
        if not math.isfinite(publish_timeout_seconds) or publish_timeout_seconds <= 0:
            raise ValueError("RabbitMQ 发布超时必须是有限的正数")

        self._url = url
        self._exchange_name = exchange_name
        self._publish_timeout_seconds = publish_timeout_seconds
        self._connection: Any = None
        self._channel: Any = None
        self._exchange: Any = None
        self._connection_lock = asyncio.Lock()

    async def _ensure_connected(self) -> None:
        """惰性初始化并复用连接；初始化过程只能同时执行一次。"""
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError(
                "aio-pika 未安装，RabbitMQ 生产者需要 aio-pika>=9.0；请安装队列可选依赖"
            ) from exc

        async with self._connection_lock:
            if self._is_ready():
                return

            previous_connection = self._connection
            self._connection = None
            self._channel = None
            self._exchange = None
            await self._close_connection(previous_connection)

            connection: Any = None
            try:
                connection = await aio_pika.connect_robust(self._url)
                channel = await connection.channel(
                    publisher_confirms=True,
                    on_return_raises=True,
                )
                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
            except BaseException:
                await self._close_connection(connection)
                raise

            self._connection = connection
            self._channel = channel
            self._exchange = exchange
            LOGGER.info(
                "RabbitMQ 生产者连接和交换机已就绪",
                extra={"exchange": self._exchange_name},
            )

    async def publish(
        self,
        *,
        topic: str,
        payload: bytes,
        idempotency_key: str,
    ) -> None:
        """将持久化消息发布到 topic，并等待 broker 的肯定确认。"""
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError("aio-pika 未安装，无法发布 RabbitMQ 消息") from exc

        await self._ensure_connected()
        exchange = self._exchange
        connection = self._connection
        if exchange is None or connection is None:
            raise RuntimeError("RabbitMQ 交换机尚未初始化")

        message = aio_pika.Message(
            body=payload,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={
                "idempotency_key": idempotency_key,
                "content_type": "application/json",
            },
        )

        try:
            confirmation = await exchange.publish(
                message,
                routing_key=topic,
                mandatory=True,
                timeout=self._publish_timeout_seconds,
            )
            self._require_positive_confirmation(confirmation)
        except asyncio.CancelledError:
            await self._invalidate_resources(connection)
            raise
        except Exception:
            LOGGER.warning("RabbitMQ 消息发布失败，已释放连接资源")
            await self._invalidate_resources(connection)
            raise

        LOGGER.debug("RabbitMQ 消息发布已确认", extra={"exchange": self._exchange_name})

    async def shutdown(self) -> None:
        """关闭连接并清空所有可复用资源。"""
        async with self._connection_lock:
            connection = self._connection
            self._connection = None
            self._channel = None
            self._exchange = None
            await self._close_connection(connection)
        LOGGER.info("RabbitMQ 生产者连接已关闭")

    async def _invalidate_resources(self, expected_connection: Any) -> None:
        """发布失败或断线后释放旧连接，避免继续复用失效通道。"""
        async with self._connection_lock:
            if self._connection is not expected_connection:
                return
            connection = self._connection
            self._connection = None
            self._channel = None
            self._exchange = None
            await self._close_connection(connection)

    async def _close_connection(self, connection: Any) -> None:
        if connection is None or self._is_closed(connection):
            return
        try:
            await connection.close()
        except Exception:
            LOGGER.warning("RabbitMQ 连接关闭失败")

    def _is_ready(self) -> bool:
        return (
            self._connection is not None
            and not self._is_closed(self._connection)
            and self._channel is not None
            and not self._is_closed(self._channel)
            and self._exchange is not None
        )

    @staticmethod
    def _is_closed(resource: Any) -> bool:
        value = getattr(resource, "is_closed", False)
        return bool(value() if callable(value) else value)

    @staticmethod
    def _require_positive_confirmation(confirmation: Any) -> None:
        """拒绝无确认、否定确认，避免把未知发布状态当成成功。"""
        if confirmation is None or confirmation is False:
            raise RuntimeError("RabbitMQ 发布未收到肯定确认")
        if type(confirmation).__name__ in {"Nack", "Reject"}:
            raise RuntimeError("RabbitMQ 发布收到否定确认")
