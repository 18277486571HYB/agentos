"""事件索引消息 Handler。

Handler 只做可靠链路编排：先从 PostgreSQL 事实源重载事件，再按 Token
预算生成并持久化 Chunk Chain（PG 持久层），最后写入 ES 检索投影：
旧事件索引（过渡期保留）与历史 Chunk 索引（新主路径）。调用方在成功
返回后才能 ACK。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING

from agentos.application.ports.event_indexer import EventIndexerPort
from agentos.domain.chunking import ChunkingConfig, chunk_event
from agentos.domain.event_content import CHUNKABLE_EVENT_TYPES
from agentos.worker.event_index_message import EventIndexMessage

if TYPE_CHECKING:
    from agentos.domain.event_chunk import EventChunk
    from agentos.domain.ports import UnitOfWork
    from agentos.infrastructure.elasticsearch.history_chunk_index import HistoryChunkIndexer

LOGGER = logging.getLogger(__name__)


class EventIndexPermanentError(Exception):
    """事件无法重载或消息不应重试。"""


class EventIndexHandler:
    """消费一条索引消息并保证 PG Chunk → Embedding → ES 的顺序。"""

    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        indexer: EventIndexerPort,
        *,
        chunking: ChunkingConfig | None = None,
        history_indexer: HistoryChunkIndexer | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._indexer = indexer
        # 为 None 时只做事件级索引，不生成 Chunk（关闭 Chunk Chain 的部署）。
        self._chunking = chunking
        # 为 None 时不写历史 Chunk 索引（检索侧回落旧的 retrieve_history）。
        self._history_indexer = history_indexer

    async def handle(self, message: EventIndexMessage) -> None:
        """处理消息；返回成功后消费者才允许 ACK。

        重载事件、写入 Chunk 与读取 Event Chain 指针都包裹在消息租户的
        数据库作用域内（RLS 行级安全）。
        """
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        chunks: list[EventChunk] = []
        prev_event_id: uuid.UUID | None = None
        next_event_id: uuid.UUID | None = None
        with tenant_scope(message.tenant_id):
            async with uow as active_uow:
                event = await active_uow.events.get_by_id(
                    message.event_id,
                    message.tenant_id,
                )
                need_commit = False
                if (
                    event is not None
                    and self._chunking is not None
                    and event.sequence is not None
                    and event.event_type.value in CHUNKABLE_EVENT_TYPES
                ):
                    # 整事件替换：阈值或 chunker_version 变化时顺带清理旧 Chunk。
                    chunks = chunk_event(event, self._chunking)
                    await active_uow.event_chunks.replace_for_event(
                        tenant_id=event.tenant_id,
                        session_id=event.session_id,
                        source_event_id=event.id,
                        chunks=chunks,
                    )
                    need_commit = True
                # 必须在 commit 之前读取导航节点：UoW 的 app.tenant_id 是事务级
                # set_config(..., true)，commit 后失效，事务外读会被 RLS 吞掉。
                if event is not None and self._history_indexer is not None:
                    node = await active_uow.event_navigation.get_node(
                        tenant_id=event.tenant_id,
                        session_id=event.session_id,
                        event_id=event.id,
                    )
                    if node is not None:
                        prev_event_id = node.prev_event_id
                        next_event_id = node.next_event_id
                if need_commit:
                    await active_uow.commit()

        if event is None:
            raise EventIndexPermanentError(f"索引消息引用的事件不存在：{message.event_id}")
        if event.tenant_id != message.tenant_id:
            raise EventIndexPermanentError(f"事件租户与索引消息不一致：{message.event_id}")

        await self._indexer.index(event)
        if self._history_indexer is not None:
            await self._history_indexer.index_event(
                event,
                chunks=chunks or None,
                prev_event_id=prev_event_id,
                next_event_id=next_event_id,
            )
        LOGGER.debug(
            "事件索引完成",
            extra={
                "event_id": str(event.id),
                "session_id": str(event.session_id),
                "sequence": event.sequence,
                "chunk_count": len(chunks),
            },
        )
