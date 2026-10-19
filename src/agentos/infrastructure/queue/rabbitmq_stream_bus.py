"""RabbitMQ 实时增量中继。

Worker 在模型流式输出时把 token 增量发布到 topic 交换机；API 进程为每个
SSE 连接声明一个排他队列，并绑定当前 Session 的路由键。

【为什么不用 Redis】增量中继曾放在 Redis 上，而 Redis 在本项目里是**可选**
组件：它一宕机，SSE 就退化为 EventStore 轮询（15 秒一批），用户看到的是
「回答整段一次性出现」。RabbitMQ 是任务执行的硬依赖——没有它任务根本不会
执行。把增量中继放到 RabbitMQ 上，流式只会在「系统整体不可用」时退化，
而不是被一个可选组件卡住。

帧消息是尽力而为的旁路：不持久化、不重放、订阅者未就绪时直接丢弃；
最终回答始终以 PostgreSQL EventStore 的 `model_response` 为准。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any, cast

from agentos.application.ports.token_stream import TokenStreamFrame

LOGGER = logging.getLogger(__name__)

_DEFAULT_EXCHANGE = "agentos.stream"
_RECONNECT_DELAY_SECONDS = 5.0
_PUBLISH_TIMEOUT_SECONDS = 2.0
_PUBLISH_RETRY_DELAY_SECONDS = 5.0
# 增量帧有时效性：订阅端处理过慢时宁可丢弃旧帧，也不让其无限堆积。
_QUEUE_MESSAGE_TTL_MS = 60_000


def _routing_key(tenant_id: str, session_id: str) -> str:
    """按租户散列 + Session 生成路由键，避免在主题里暴露原始租户标识。"""

    tenant_key = hashlib.sha256(tenant_id.encode()).hexdigest()[:16]
    return f"stream.{tenant_key}.{session_id}"


def _valid_frame(value: object, tenant_id: str, session_id: str) -> bool:
    """只放行结构完整且确实属于当前 Session 的帧，防止错投递。"""

    if not isinstance(value, dict):
        return False
    valid = (
        value.get("tenant_id") == tenant_id
        and value.get("session_id") == session_id
        and value.get("event") in {"stream_start", "delta", "delta_reset", "stream_end"}
        and all(
            isinstance(value.get(key), str) for key in ("task_id", "run_id", "stream_id")
        )
        and isinstance(value.get("step_index"), int)
        and isinstance(value.get("delta_sequence"), int)
    )
    if value.get("event") == "delta":
        valid = valid and value.get("kind") in {"content", "reasoning"} and isinstance(
            value.get("text"), str
        )
    return valid


class RabbitMQTokenStreamBus:
    """同时实现增量发布与订阅的 RabbitMQ 中继。

    发布端复用一条连接、一个通道和一个交换机；订阅端按 SSE 连接各自声明
    排他队列（连接断开即自动删除，不留下孤儿队列）。
    """

    def __init__(self, url: str, exchange_name: str = _DEFAULT_EXCHANGE) -> None:
        if not url:
            raise ValueError("RabbitMQ URL 不能为空，请通过 AGENTOS_RABBITMQ_URL 配置")
        if not exchange_name:
            raise ValueError("RabbitMQ 实时增量交换机名称不能为空")
        self._url = url
        self._exchange_name = exchange_name
        self._connection: Any = None
        self._channel: Any = None
        self._exchange: Any = None
        self._connect_lock = asyncio.Lock()
        self._retry_after = 0.0

    async def start(self) -> bool:
        """启动时预热发布连接；失败只记录日志，发布端会在后续调用中重试。"""

        try:
            await self._ensure_exchange()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.warning("RabbitMQ 实时增量发布器预热失败，将在首次发布时重试")
            return False
        return True

    async def publish(self, frame: TokenStreamFrame) -> None:
        """发布一帧增量；失败只做退避，绝不阻断任务执行。"""

        if time.monotonic() < self._retry_after:
            return
        try:
            async with asyncio.timeout(_PUBLISH_TIMEOUT_SECONDS):
                exchange = await self._ensure_exchange()
                aio_pika = self._import_aio_pika()
                await exchange.publish(
                    aio_pika.Message(
                        body=json.dumps(frame, ensure_ascii=False).encode("utf-8"),
                        delivery_mode=aio_pika.DeliveryMode.NOT_PERSISTENT,
                        content_type="application/json",
                    ),
                    routing_key=_routing_key(frame["tenant_id"], frame["session_id"]),
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            self._retry_after = time.monotonic() + _PUBLISH_RETRY_DELAY_SECONDS
            LOGGER.warning("RabbitMQ 实时增量发布不可用，最终响应仍通过 EventStore 交付")
            await self._invalidate()

    async def subscribe(
        self, *, tenant_id: str, session_id: uuid.UUID
    ) -> AsyncIterator[TokenStreamFrame]:
        """订阅单个 Session 的增量帧；连接异常时 5 秒后自动重连。"""

        session_key = str(session_id)
        routing_key = _routing_key(tenant_id, session_key)
        while True:
            connection: Any = None
            try:
                aio_pika = self._import_aio_pika()
                connection = await aio_pika.connect_robust(self._url)
                channel = await connection.channel()
                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
                queue = await channel.declare_queue(
                    name=f"agentos.stream.sse.{uuid.uuid4().hex}",
                    durable=False,
                    exclusive=True,
                    auto_delete=True,
                    arguments={"x-message-ttl": _QUEUE_MESSAGE_TTL_MS},
                )
                await queue.bind(exchange, routing_key=routing_key)
                LOGGER.info("RabbitMQ 实时增量订阅已就绪")
                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        frame = self._parse(message.body)
                        # 增量帧无需重投：无论是否合法都直接确认，避免未确认消息堆积。
                        await message.ack()
                        if frame is not None and _valid_frame(frame, tenant_id, session_key):
                            yield cast(TokenStreamFrame, frame)
            except asyncio.CancelledError:
                raise
            except (ImportError, OSError):
                raise
            except Exception:
                LOGGER.warning(
                    "RabbitMQ 实时增量订阅中断，5 秒后重连；事实事件仍由 EventStore 轮询兜底"
                )
                await asyncio.sleep(_RECONNECT_DELAY_SECONDS)
            finally:
                if connection is not None:
                    with contextlib.suppress(Exception):
                        await connection.close()

    async def aclose(self) -> None:
        await self._invalidate()

    async def _ensure_exchange(self) -> Any:
        """惰性建立并复用发布连接；并发调用只初始化一次。"""

        async with self._connect_lock:
            if self._exchange is not None:
                return self._exchange
            aio_pika = self._import_aio_pika()
            connection: Any = None
            try:
                connection = await aio_pika.connect_robust(self._url)
                channel = await connection.channel(publisher_confirms=False)
                exchange = await channel.declare_exchange(
                    self._exchange_name,
                    aio_pika.ExchangeType.TOPIC,
                    durable=True,
                )
            except BaseException:
                if connection is not None:
                    with contextlib.suppress(Exception):
                        await connection.close()
                raise
            self._connection = connection
            self._channel = channel
            self._exchange = exchange
            LOGGER.info(
                "RabbitMQ 实时增量发布器已就绪", extra={"exchange": self._exchange_name}
            )
            return exchange

    async def _invalidate(self) -> None:
        """发布失败后丢弃旧连接，避免继续复用失效通道。"""

        async with self._connect_lock:
            connection = self._connection
            self._connection = None
            self._channel = None
            self._exchange = None
            if connection is not None:
                with contextlib.suppress(Exception):
                    await connection.close()

    @staticmethod
    def _import_aio_pika() -> Any:
        try:
            import aio_pika
        except ImportError as exc:
            raise ImportError(
                "aio-pika 未安装，实时增量中继需要 aio-pika>=9.0；请安装队列可选依赖"
            ) from exc
        return aio_pika

    @staticmethod
    def _parse(body: bytes | str) -> object:
        try:
            return json.loads(body)
        except (ValueError, TypeError):
            return None
