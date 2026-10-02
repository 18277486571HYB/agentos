"""RabbitMQProducer：基于 aio-pika 实现 QueueProducer，替换 OutboxRelay 中的 stub。

规则：
- 使用 aio-pika 的持久化消息（delivery_mode=PERSISTENT）保证 Broker 重启后消息不丢失。
- 交换机类型使用 topic，routing_key 格式为 topic 字段内容，便于按租户或类型路由。
- idempotency_key 写入消息 headers，消费方可用于幂等去重。
- 连接和 Channel 复用（不为每条消息重建），Channel 异常时自动重连。
- 连接参数从配置注入，不硬编码。
"""

from __future__ import annotations

import logging
from typing import Any

LOGGER = logging.getLogger(__name__)

# 默认交换机名称；可通过构造函数覆盖
_DEFAULT_EXCHANGE = "agentos.tasks"
# 消息持久化投递模式
_DELIVERY_MODE_PERSISTENT = 2


class RabbitMQProducer:
    """基于 aio-pika 的 Queue 消息发布实现。

    替换 OutboxRelay 中的 QueueProducer stub。
    连接在首次 publish() 时惰性初始化，由调用方负责调用 shutdown() 关闭。

    使用方式：
        producer = RabbitMQProducer(url="amqp://guest:guest@localhost/")
        await producer.publish(
            topic="agentos.tasks",
            payload=msg.to_bytes(),
            idempotency_key=msg.idempotency_key,
        )
        await producer.shutdown()
    """

    def __init__(
        self,
        url: str,
        exchange_name: str = _DEFAULT_EXCHANGE,
    ) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空，请通过 AGENTOS_RABBITMQ_URL 配置")
        self._url = url
        self._exchange_name = exchange_name
        self._connection: Any = None   # aio_pika.RobustConnection
        self._channel: Any = None      # aio_pika.Channel
        self._exchange: Any = None     # aio_pika.Exchange

    async def _ensure_connected(self) -> None:
        """惰性初始化并复用连接；连接已断开时自动重建。"""
        try:
            import aio_pika  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "aio-pika 未安装，RabbitMQ 生产者需要 aio-pika>=9.0。"
                "请在引入 RabbitMQ 时添加该依赖：uv add 'aio-pika>=9.0,<10'"
            ) from exc

        if self._connection is None or self._connection.is_closed:
            LOGGER.info("建立 RabbitMQ 连接", extra={"url_masked": self._mask_url()})
            # RobustConnection 在断线时自动重连，不需要手动重试
            self._connection = await aio_pika.connect_robust(self._url)
            self._channel = await self._connection.channel()
            # 声明持久化 topic 交换机（已存在时幂等）
            self._exchange = await self._channel.declare_exchange(
                self._exchange_name,
                aio_pika.ExchangeType.TOPIC,
                durable=True,
            )
            LOGGER.info(
                "RabbitMQ 连接和交换机已就绪",
                extra={"exchange": self._exchange_name},
            )

    async def publish(
        self,
        *,
        topic: str,
        payload: bytes,
        idempotency_key: str,
    ) -> None:
        """发布消息到指定 topic；idempotency_key 写入消息 headers 供消费方去重。

        topic 作为 routing_key，消费方通过绑定模式（如 "agentos.tasks.#"）路由。
        消息标记为持久化，确保 Broker 重启后不丢失。
        """
        try:
            import aio_pika  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError("aio-pika 未安装") from exc

        await self._ensure_connected()

        message = aio_pika.Message(
            body=payload,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={
                "idempotency_key": idempotency_key,
                "content_type": "application/json",
            },
        )

        try:
            await self._exchange.publish(message, routing_key=topic)
            LOGGER.debug(
                "消息已发布到 RabbitMQ",
                extra={"topic": topic, "idempotency_key": idempotency_key},
            )
        except Exception as exc:
            # 连接层异常时重置，下次 publish 触发重连
            LOGGER.warning(
                "RabbitMQ 消息发布失败，重置连接",
                extra={"topic": topic},
                exc_info=True,
            )
            self._connection = None
            self._channel = None
            self._exchange = None
            raise

    async def shutdown(self) -> None:
        """关闭连接；Worker 进程退出时调用。"""
        if self._connection and not self._connection.is_closed:
            await self._connection.close()
            LOGGER.info("RabbitMQ 连接已关闭")
        self._connection = None
        self._channel = None
        self._exchange = None

    def _mask_url(self) -> str:
        """将 URL 中的密码替换为 *** 后返回，用于日志。"""
        try:
            from urllib.parse import urlparse, urlunparse
            parsed = urlparse(self._url)
            if parsed.password:
                masked = parsed._replace(
                    netloc=f"{parsed.username}:***@{parsed.hostname}"
                    + (f":{parsed.port}" if parsed.port else "")
                )
                return urlunparse(masked)
        except Exception:
            pass
        return "amqp://***"
