"""OutboxRelay：使用数据库 claim lease 的可靠消息投递 Worker。

规则：
- 通过 PostgreSQL ``FOR UPDATE SKIP LOCKED`` 领取消息，多个 Relay 可并行工作。
- claim 事务在外部发布前结束，不在数据库事务中持有连接锁。
- 发布成功或失败后必须携带 lease token 更新状态，防止旧 Relay 覆盖新领取者。
- 发布成功、状态确认前进程崩溃时允许重复投递；下游必须使用幂等键。
- 达到最大尝试次数的消息保留在 Outbox 数据库中作为 DLQ 终态。
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.outbox_repository import (
    OutboxMessage,
    PostgresOutboxRepository,
)

LOGGER = logging.getLogger(__name__)


class OutboxRelay:
    """轮询、领取并投递 Outbox 消息。

    多库部署:scan_pools 提供租户库池列表时,每轮逐库领取(库间独立,
    单库故障不影响其他库);未提供时保持单池行为。
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        queue_producer: QueueProducer,
        *,
        worker_id: str | None = None,
        batch_size: int = 50,
        poll_interval_seconds: float = 1.0,
        lease_seconds: int = 60,
        max_attempts: int = 10,
        retry_base_seconds: float = 1.0,
        retry_max_seconds: float = 300.0,
        scan_pools_provider: Callable[[], Awaitable[list[asyncpg.Pool]]] | None = None,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size 必须大于 0")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds 必须大于 0")
        if max_attempts <= 0:
            raise ValueError("max_attempts 必须大于 0")
        self._pool = pool
        self._scan_pools_provider = scan_pools_provider
        self._producer = queue_producer
        self._worker_id = worker_id or f"outbox-relay-{uuid.uuid4().hex}"
        self._batch_size = batch_size
        self._poll_interval = poll_interval_seconds
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._retry_base_seconds = retry_base_seconds
        self._retry_max_seconds = retry_max_seconds
        self._stop_event = asyncio.Event()
        self._running = False

    async def _scan_pools(self) -> list[asyncpg.Pool]:
        if self._scan_pools_provider is None:
            return [self._pool]
        pools = await self._scan_pools_provider()
        return pools if pools else [self._pool]

    async def run_forever(self) -> None:
        """持续领取和投递，直到收到停止信号。"""
        self._running = True
        LOGGER.info(
            "OutboxRelay 启动，worker_id=%s，poll_interval=%.1fs",
            self._worker_id,
            self._poll_interval,
        )
        while self._running:
            try:
                delivered = await self.run_once()
                if delivered == 0:
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=self._poll_interval)
                    except TimeoutError:
                        pass
            except asyncio.CancelledError:
                break
            except Exception:
                LOGGER.exception("OutboxRelay 单轮投递异常，等待后重试")
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=max(self._poll_interval * 2, 0.1)
                    )
                except TimeoutError:
                    pass
        LOGGER.info("OutboxRelay 已停止")

    async def run_once(self) -> int:
        """领取并处理一批消息,返回成功确认的消息数。"""
        delivered = 0
        for pool in await self._scan_pools():
            try:
                delivered += await self._run_once_single_pool(pool)
            except Exception:
                LOGGER.exception("OutboxRelay 单库投递异常，跳过该库")
        return delivered

    async def _run_once_single_pool(self, pool: asyncpg.Pool) -> int:
        now = datetime.now(UTC)
        lease_token = uuid.uuid4()
        async with pool.acquire() as conn:
            repository = PostgresOutboxRepository(conn)
            messages = await repository.claim_pending(
                limit=self._batch_size,
                lease_owner=self._worker_id,
                lease_token=lease_token,
                now=now,
                lease_expires_at=now + timedelta(seconds=self._lease_seconds),
            )

        delivered = 0
        for message in messages:
            if await self._deliver_one(message, lease_token, pool):
                delivered += 1
        LOGGER.info(
            "OutboxRelay 本轮投递完成，成功=%d，领取=%d",
            delivered,
            len(messages),
        )
        return delivered

    async def _deliver_one(
        self, message: OutboxMessage, lease_token: uuid.UUID, pool: asyncpg.Pool
    ) -> bool:
        try:
            await self._producer.publish(
                topic=message.topic,
                payload=message.payload,
                idempotency_key=message.idempotency_key,
            )
        except Exception as exc:
            error = f"publish failed: {type(exc).__name__}"
            async with pool.acquire() as conn:
                repository = PostgresOutboxRepository(conn)
                if message.attempt_count >= self._max_attempts:
                    updated = await repository.mark_failed(
                        message_id=message.id,
                        lease_owner=self._worker_id,
                        lease_token=lease_token,
                        failed_at=datetime.now(UTC),
                        failure_reason=error,
                    )
                    if updated:
                        LOGGER.error(
                            "Outbox 消息达到最大尝试次数，进入数据库 DLQ",
                            extra={
                                "message_id": str(message.id),
                                "attempt_count": message.attempt_count,
                            },
                        )
                else:
                    delay = self._retry_delay(message.attempt_count)
                    updated = await repository.mark_retry(
                        message_id=message.id,
                        lease_owner=self._worker_id,
                        lease_token=lease_token,
                        next_attempt_at=datetime.now(UTC) + timedelta(seconds=delay),
                        last_error=error,
                    )
                    if updated:
                        LOGGER.warning(
                            "Outbox 消息投递失败，已安排退避重试",
                            extra={
                                "message_id": str(message.id),
                                "attempt_count": message.attempt_count,
                                "retry_delay_seconds": delay,
                            },
                        )
            return False

        async with pool.acquire() as conn:
            repository = PostgresOutboxRepository(conn)
            updated = await repository.mark_delivered(
                message_id=message.id,
                lease_owner=self._worker_id,
                lease_token=lease_token,
                delivered_at=datetime.now(UTC),
            )
        if not updated:
            LOGGER.warning(
                "Outbox 消息发布成功但租约已失效，保留消息供幂等重试",
                extra={"message_id": str(message.id)},
            )
        return updated

    def _retry_delay(self, attempt_count: int) -> float:
        exponent = max(attempt_count - 1, 0)
        return float(min(self._retry_base_seconds * (2**exponent), self._retry_max_seconds))

    def stop(self) -> None:
        """请求停止并立即唤醒等待中的 Relay。"""
        self._running = False
        self._stop_event.set()


class QueueProducer:
    """Queue 发布端口。"""

    async def publish(self, *, topic: str, payload: bytes, idempotency_key: str) -> None:
        raise NotImplementedError("QueueProducer 必须由真实消息代理实现")

    async def shutdown(self) -> None:
        """关闭发布器持有的连接和通道。"""
        raise NotImplementedError("QueueProducer 必须由真实消息代理实现")
