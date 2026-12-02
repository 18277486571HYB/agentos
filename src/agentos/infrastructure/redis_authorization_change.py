"""授权快照 Redis 版本通知总线 + 周期对账。

Pub/Sub 不保证投递：订阅断线期间发布的消息会永久丢失。监听循环内置周期
对账回调，丢失的通知最迟在一个对账周期后被拉取兜底收敛。
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

LOGGER = logging.getLogger(__name__)
_CHANNEL = "chat-auth:authorization:changed"

# 对账间隔：授权同步是低频事件，这个间隔足够兜底且不会给 chat-auth 压力。
_RECONCILE_INTERVAL_SECONDS = 300.0


class RedisAuthorizationChangeBus:
    def __init__(
        self,
        url: str,
        on_changed: Callable[[dict[str, Any]], Awaitable[object]],
        tenants_provider: Callable[[], Awaitable[list[str]]] | None = None,
        reconcile_interval_seconds: float = _RECONCILE_INTERVAL_SECONDS,
    ) -> None:
        self._client = Redis.from_url(
            url, decode_responses=True, socket_connect_timeout=0.5, socket_timeout=2.0
        )
        self._on_changed = on_changed
        # 返回当前应同步的租户 ID 列表；为 None 时跳过周期对账。
        self._tenants_provider = tenants_provider
        self._reconcile_interval = reconcile_interval_seconds

    async def listen(self) -> None:
        last_reconcile = 0.0
        while True:
            try:
                async with self._client.pubsub() as subscription:
                    await subscription.subscribe(_CHANNEL)
                    while True:
                        message = await subscription.get_message(
                            ignore_subscribe_messages=True, timeout=1.0
                        )
                        if message is None:
                            # 空闲期做周期对账：Pub/Sub 丢消息的兜底收敛。
                            import time

                            now = time.monotonic()
                            if (
                                self._tenants_provider is not None
                                and now - last_reconcile >= self._reconcile_interval
                            ):
                                last_reconcile = now
                                try:
                                    for tenant_id in await self._tenants_provider():
                                        await self._on_changed({"tenant_id": tenant_id})
                                except Exception:
                                    LOGGER.exception("授权快照周期对账失败")
                            continue
                        data = message.get("data")
                        if isinstance(data, str):
                            payload = json.loads(data)
                            if (
                                isinstance(payload, dict)
                                and payload.get("system_code") == "agentos"
                            ):
                                await self._on_changed(payload)
            except asyncio.CancelledError:
                raise
            except (RedisError, OSError, TimeoutError, ValueError):
                LOGGER.warning("授权变更订阅中断，5 秒后重连")
                await asyncio.sleep(5.0)

    async def aclose(self) -> None:
        await self._client.aclose()
