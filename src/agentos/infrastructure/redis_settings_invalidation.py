"""Redis 设置失效总线：跨进程广播设置缓存失效。

规则：
- 复用 AGENTOS_REDIS_URL（本地 56379）；Redis 不可用时静默降级，绝不阻断写入。
- publish 只发一个很小的 JSON 消息；订阅失败按 5 秒退避重连。
- 只承载缓存失效信号，不是事实源：真正的设置数据始终以 PostgreSQL 为准。
"""

from __future__ import annotations

import asyncio
import json
import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

from agentos.domain.ports_settings import SettingsResolver

LOGGER = logging.getLogger(__name__)

_CHANNEL = "agentos:settings:invalidated"


class RedisSettingsInvalidationBus:
    """基于 Redis Pub/Sub 的设置失效广播实现。"""

    def __init__(self, url: str, resolver: SettingsResolver) -> None:
        self._client = Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=0.5,
            socket_timeout=2.0,
        )
        self._resolver = resolver

    async def publish(self, *, tenant_id: str | None) -> None:
        """广播失效事件；Redis 不可用时仅记录调试日志，不抛错。"""
        try:
            async with asyncio.timeout(1.0):
                await self._client.publish(
                    _CHANNEL,
                    json.dumps({"tenant_id": tenant_id}, ensure_ascii=False),
                )
        except (RedisError, OSError, TimeoutError):
            LOGGER.warning("设置失效广播失败，依赖 TTL 兜底收敛")

    async def listen(self) -> None:
        """订阅失效事件并失效本地缓存；断线后 5 秒重连，直到被取消。"""
        while True:
            try:
                async with self._client.pubsub() as subscription:
                    await subscription.subscribe(_CHANNEL)
                    while True:
                        message = await subscription.get_message(
                            ignore_subscribe_messages=True, timeout=1.0
                        )
                        if message is None:
                            continue
                        self._apply(message.get("data"))
            except asyncio.CancelledError:
                raise
            except (RedisError, OSError, TimeoutError):
                LOGGER.warning("设置失效订阅中断，5 秒后重连")
                await asyncio.sleep(5.0)

    def _apply(self, data: object) -> None:
        if not isinstance(data, str):
            return
        try:
            payload = json.loads(data)
        except (ValueError, TypeError):
            return
        if not isinstance(payload, dict):
            return
        tenant_id = payload.get("tenant_id")
        self._resolver.invalidate(tenant_id if isinstance(tenant_id, str) else None)

    async def aclose(self) -> None:
        await self._client.aclose()
