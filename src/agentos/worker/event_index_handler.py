"""事件索引消息 Handler。

Handler 只做可靠链路编排：先从 PostgreSQL 事实源重载事件，再调用
EventIndexerPort 生成 embedding 并写入 ES。调用方在成功返回后才能 ACK。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.application.ports.event_indexer import EventIndexerPort
from agentos.worker.event_index_message import EventIndexMessage

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

LOGGER = logging.getLogger(__name__)


class EventIndexPermanentError(Exception):
    """事件无法重载或消息不应重试。"""


class EventIndexHandler:
    """消费一条索引消息并保证 PG → Embedding → ES 的顺序。"""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        indexer: EventIndexerPort,
    ) -> None:
        self._uow_factory = uow_factory
        self._indexer = indexer

    async def handle(self, message: EventIndexMessage) -> None:
        """处理消息；返回成功后消费者才允许 ACK。

        重载事件的过程包裹在消息租户的数据库作用域内（RLS 行级安全）。
        """
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        with tenant_scope(message.tenant_id):
            async with uow as active_uow:
                event = await active_uow.events.get_by_id(
                    message.event_id,
                    message.tenant_id,
                )

        if event is None:
            raise EventIndexPermanentError(f"索引消息引用的事件不存在：{message.event_id}")
        if event.tenant_id != message.tenant_id:
            raise EventIndexPermanentError(f"事件租户与索引消息不一致：{message.event_id}")

        await self._indexer.index(event)
        LOGGER.debug(
            "事件索引完成",
            extra={
                "event_id": str(event.id),
                "session_id": str(event.session_id),
                "sequence": event.sequence,
            },
        )
