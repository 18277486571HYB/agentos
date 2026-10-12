from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator
from typing import cast

from redis.asyncio import Redis
from redis.exceptions import RedisError

from agentos.application.ports.token_stream import TokenStreamFrame

LOGGER = logging.getLogger(__name__)


def _channel(tenant_id: str, session_id: str) -> str:
    tenant_key = hashlib.sha256(tenant_id.encode()).hexdigest()
    return f"agentos:stream:{tenant_key}:{session_id}"


class RedisTokenStreamBus:
    def __init__(self, url: str) -> None:
        self._client = Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=0.5,
            socket_timeout=2.0,
        )
        self._retry_after = 0.0

    async def publish(self, frame: TokenStreamFrame) -> None:
        if time.monotonic() < self._retry_after:
            return
        try:
            async with asyncio.timeout(0.5):
                await self._client.publish(
                    _channel(frame["tenant_id"], frame["session_id"]),
                    json.dumps(frame, ensure_ascii=False),
                )
        except (RedisError, OSError, TimeoutError):
            self._retry_after = time.monotonic() + 5.0
            LOGGER.warning("Redis 实时推送不可用，最终响应仍通过 EventStore 交付")

    async def subscribe(
        self, *, tenant_id: str, session_id: uuid.UUID
    ) -> AsyncIterator[TokenStreamFrame]:
        channel = _channel(tenant_id, str(session_id))
        while True:
            try:
                async with self._client.pubsub() as subscription:
                    await subscription.subscribe(channel)
                    while True:
                        message = await subscription.get_message(
                            ignore_subscribe_messages=True, timeout=1.0
                        )
                        if message is None:
                            continue
                        try:
                            frame = json.loads(message["data"])
                        except (ValueError, TypeError):
                            continue
                        if self._valid_frame(frame, tenant_id, str(session_id)):
                            yield cast(TokenStreamFrame, frame)
            except (RedisError, OSError, TimeoutError):
                LOGGER.warning("Redis 订阅中断，保留事实事件轮询，5 秒后重连")
                await asyncio.sleep(5.0)

    @staticmethod
    def _valid_frame(value: object, tenant_id: str, session_id: str) -> bool:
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

    async def aclose(self) -> None:
        await self._client.aclose()
