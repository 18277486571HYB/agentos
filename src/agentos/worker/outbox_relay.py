"""OutboxRelay：Outbox 表轮询与消息投递 Worker。

规则：
- 从 outbox 表读取未投递消息，通过 Queue 发送后标记 delivered_at。
- 投递失败时不更新 delivered_at，保留消息供下次重试。
- 与业务事务完全解耦，仅负责消息投递，不修改业务状态。
- 不得在投递循环中持有数据库事务；每条消息独立处理。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.worker.message import TaskMessage

LOGGER = logging.getLogger(__name__)

_SQL_DIR = Path(__file__).parent.parent / "infrastructure" / "postgres" / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_OUTBOX_FETCH = _load_sql("outbox_fetch_pending.sql")
_SQL_OUTBOX_MARK_DELIVERED = _load_sql("outbox_mark_delivered.sql")


class OutboxRelay:
    """轮询 outbox 表并将消息投递到 Queue 的后台 Worker。

    使用方式：
        relay = OutboxRelay(pool=pool, queue_producer=producer, batch_size=50)
        await relay.run_once()           # 单轮投递（测试用）
        await relay.run_forever()        # 持续轮询（生产用）

    停止：将 _running 设为 False 或取消 Task 即可优雅退出。
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        queue_producer: "QueueProducer",
        *,
        batch_size: int = 50,
        poll_interval_seconds: float = 1.0,
    ) -> None:
        self._pool = pool
        self._producer = queue_producer
        self._batch_size = batch_size
        self._poll_interval = poll_interval_seconds
        self._running = False

    async def run_forever(self) -> None:
        """持续轮询 outbox 表，直到收到停止信号。"""
        self._running = True
        LOGGER.info("OutboxRelay 启动，poll_interval=%.1fs", self._poll_interval)
        while self._running:
            try:
                delivered = await self.run_once()
                if delivered == 0:
                    await asyncio.sleep(self._poll_interval)
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("OutboxRelay 单轮投递异常，等待后重试")
                await asyncio.sleep(self._poll_interval * 2)
        LOGGER.info("OutboxRelay 已停止")

    async def run_once(self) -> int:
        """执行一轮 outbox 投递，返回成功投递的消息数量。"""
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(_SQL_OUTBOX_FETCH, self._batch_size)

        if not rows:
            return 0

        delivered = 0
        for row in rows:
            msg_id: str = str(row["id"])
            topic: str = str(row["topic"])
            payload: bytes = bytes(row["payload"])
            idempotency_key: str = str(row["idempotency_key"])

            try:
                await self._producer.publish(
                    topic=topic,
                    payload=payload,
                    idempotency_key=idempotency_key,
                )
                async with self._pool.acquire() as conn:
                    await conn.execute(
                        _SQL_OUTBOX_MARK_DELIVERED,
                        datetime.now(UTC),
                        msg_id,
                    )
                delivered += 1
            except Exception:
                LOGGER.warning(
                    "Outbox 消息投递失败，保留重试",
                    extra={"message_id": msg_id, "topic": topic},
                    exc_info=True,
                )

        LOGGER.info("OutboxRelay 本轮投递完成，成功=%d，批次=%d", delivered, len(rows))
        return delivered

    def stop(self) -> None:
        """请求停止投递循环。"""
        self._running = False


class QueueProducer:
    """Queue 消息发布端口的内存 Stub（生产环境由 RabbitMQ/Kafka 适配器替换）。

    步骤六仅提供接口契约和本地 stub；真实 Queue 适配器在步骤六集成阶段引入。
    """

    async def publish(self, *, topic: str, payload: bytes, idempotency_key: str) -> None:
        """发布消息到指定 topic；幂等键由上层保证。"""
        LOGGER.debug(
            "QueueProducer.publish [stub]",
            extra={"topic": topic, "idempotency_key": idempotency_key},
        )


class LocalQueueProducer(QueueProducer):
    """In-process queue used by local/test workers.

    Unlike the historical logging-only stub, this adapter delivers messages to a
    local consumer so a development worker exercises the same TaskHandler path as
    the RabbitMQ deployment.
    """

    def __init__(self) -> None:
        self._messages: asyncio.Queue[bytes] = asyncio.Queue()

    async def publish(self, *, topic: str, payload: bytes, idempotency_key: str) -> None:
        await self._messages.put(payload)
        LOGGER.debug(
            "Local queue message published",
            extra={"topic": topic, "idempotency_key": idempotency_key},
        )

    async def receive(self) -> bytes:
        return await self._messages.get()

    async def shutdown(self) -> None:
        """Keep the method compatible with RabbitMQProducer shutdown handling."""
