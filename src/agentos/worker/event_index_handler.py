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
from agentos.domain.event import AgentEvent
from agentos.domain.event_content import CHUNKABLE_EVENT_TYPES
from agentos.worker.event_index_message import EventIndexMessage

if TYPE_CHECKING:
    from agentos.domain.event_chunk import EventChunk
    from agentos.domain.ports import UnitOfWork
    from agentos.infrastructure.elasticsearch.history_chunk_index import (
        HistoryChunkIndexer,
        HistoryIndexItem,
    )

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
        legacy_index_enabled: bool = True,
    ) -> None:
        self._uow_factory = uow_factory
        self._indexer = indexer
        # 为 None 时只做事件级索引，不生成 Chunk（关闭 Chunk Chain 的部署）。
        self._chunking = chunking
        # 为 None 时不写历史 Chunk 索引（检索侧回落旧的 retrieve_history）。
        self._history_indexer = history_indexer
        # 启用 history_indexer 后默认关闭旧索引双写，砍掉一半 Embedding 与 ES 写入开销。
        self._legacy_index_enabled = legacy_index_enabled

    async def _prepare_one(
        self, message: EventIndexMessage
    ) -> tuple[AgentEvent, list[EventChunk], uuid.UUID | None, uuid.UUID | None]:
        """在租户 RLS 作用域内重载事件、持久化 Chunk 并读取导航指针。"""
        from agentos.domain.trace_context import trace_scope
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        chunks: list[EventChunk] = []
        prev_event_id: uuid.UUID | None = None
        next_event_id: uuid.UUID | None = None
        with trace_scope(message.trace_id), tenant_scope(message.tenant_id):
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
        return event, chunks, prev_event_id, next_event_id

    async def handle(
        self,
        message: EventIndexMessage,
        *,
        delete_existing: bool = False,
    ) -> None:
        """处理单条消息；返回成功后消费者才允许 ACK。"""
        from agentos.domain.trace_context import trace_scope

        with trace_scope(message.trace_id):
            event, chunks, prev_event_id, next_event_id = await self._prepare_one(message)

            if self._history_indexer is None or self._legacy_index_enabled:
                await self._indexer.index(event)
            if self._history_indexer is not None:
                await self._history_indexer.index_event(
                    event,
                    chunks=chunks or None,
                    prev_event_id=prev_event_id,
                    next_event_id=next_event_id,
                    delete_existing=delete_existing,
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

    async def handle_batch(
        self,
        messages: list[EventIndexMessage],
        *,
        delete_existing: bool = False,
    ) -> tuple[list[int], dict[int, Exception]]:
        """微批处理多条索引消息：逐条完成 PG 准备，再合并为单次 Embedding + ES Bulk。

        单条不可恢复错误（事件不存在/租户不匹配）隔离记录在 failed 中，不拖垮同批其余消息。
        """
        from agentos.infrastructure.elasticsearch.history_chunk_index import HistoryIndexItem

        prepared_indices: list[int] = []
        prepared_events: list[AgentEvent] = []
        history_items: list[HistoryIndexItem] = []
        failed: dict[int, Exception] = {}

        for idx, message in enumerate(messages):
            try:
                event, chunks, prev_event_id, next_event_id = await self._prepare_one(message)
            except Exception as exc:
                failed[idx] = exc
                continue
            prepared_indices.append(idx)
            prepared_events.append(event)
            history_items.append(
                HistoryIndexItem(
                    event=event,
                    chunks=chunks or None,
                    prev_event_id=prev_event_id,
                    next_event_id=next_event_id,
                )
            )

        if not prepared_indices:
            return [], failed

        try:
            if self._history_indexer is None or self._legacy_index_enabled:
                await self._indexer.index_batch(prepared_events)
            if self._history_indexer is not None:
                await self._history_indexer.index_events_batch(
                    history_items,
                    delete_existing=delete_existing,
                )
        except Exception as exc:
            for idx in prepared_indices:
                failed[idx] = exc
            return [], failed

        LOGGER.debug(
            "事件微批索引完成",
            extra={"batch_size": len(prepared_indices), "failed_count": len(failed)},
        )
        return prepared_indices, failed
