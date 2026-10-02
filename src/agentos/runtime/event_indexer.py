"""EventIndexer：事件写入 EventStore 后异步触发 ES 索引。

规则：
- 索引操作异步执行，不阻塞主推理流程；失败时只记录日志，不中断 Task。
- 每条事件按 session_id + sequence + role + content 写入 ES，供后续检索。
- 索引写入失败不影响业务一致性（EventStore 才是 source of truth）。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from agentos.domain.event import AgentEvent, EventType

LOGGER = logging.getLogger(__name__)

# 只索引这些事件类型（对话消息），其他生命周期事件不需要检索
_INDEXABLE_EVENT_TYPES = frozenset({
    EventType.USER_MESSAGE,
    EventType.MODEL_RESPONSE,
    EventType.TOOL_RESULT,
})


@runtime_checkable
class EventIndexerPort(Protocol):
    """事件索引端口。"""

    async def index(self, event: AgentEvent) -> None:
        """将事件写入搜索索引；失败时抛异常，由调用方决定是否降级。"""
        ...


class NoopEventIndexer:
    """空操作事件索引器（本地开发 stub）。"""

    async def index(self, event: AgentEvent) -> None:
        pass


class ESEventIndexer:
    """Elasticsearch 事件索引器，写入对话历史供 ES 混合检索使用。

    索引格式（每条文档）：
    {
        "session_id": "...",
        "tenant_id": "...",
        "sequence": 42,
        "event_type": "user_message",
        "role": "user",
        "content": "...",
        "occurred_at": "2026-01-01T00:00:00Z"
    }
    """

    def __init__(
        self,
        es_url: str,
        index_name: str = "agentos_events",
        api_key: str = "",
    ) -> None:
        if not es_url:
            raise ValueError("ES URL 不能为空，请配置 AGENTOS_ES_URL")
        self._es_url = es_url
        self._index_name = index_name
        self._api_key = api_key
        self._client: Any = None

    async def _get_client(self) -> Any:
        """惰性初始化 ES 客户端（延迟导入 elasticsearch-py）。"""
        if self._client is None:
            try:
                from elasticsearch import AsyncElasticsearch  # type: ignore[import-untyped]
            except ImportError as exc:
                raise ImportError(
                    "elasticsearch 未安装，ES 事件索引需要 elasticsearch>=8.0。"
                    "请添加依赖：uv add 'elasticsearch>=8.0,<9'"
                ) from exc

            kwargs: dict[str, Any] = {"hosts": [self._es_url]}
            if self._api_key:
                kwargs["api_key"] = self._api_key
            self._client = AsyncElasticsearch(**kwargs)
        return self._client

    async def index(self, event: AgentEvent) -> None:
        """将事件写入 ES 索引；只索引对话消息类事件。"""
        if event.event_type not in _INDEXABLE_EVENT_TYPES:
            return

        role = _event_to_role(event)
        content = _extract_content(event)
        if not content:
            return

        doc = {
            "session_id": str(event.session_id),
            "tenant_id": event.tenant_id,
            "sequence": event.sequence,
            "event_type": event.event_type.value,
            "role": role,
            "content": content,
            "occurred_at": event.occurred_at.isoformat(),
        }

        doc_id = f"{event.session_id}_{event.sequence}"
        client = await self._get_client()
        await client.index(
            index=self._index_name,
            id=doc_id,
            document=doc,
        )

    async def shutdown(self) -> None:
        """关闭 ES 客户端连接。"""
        if self._client is not None:
            await self._client.close()
            self._client = None


def _event_to_role(event: AgentEvent) -> str:
    if event.event_type == EventType.USER_MESSAGE:
        return "user"
    elif event.event_type == EventType.MODEL_RESPONSE:
        return "assistant"
    else:
        return "tool"


def _extract_content(event: AgentEvent) -> str:
    if event.event_type == EventType.USER_MESSAGE:
        return str(event.payload.get("content", ""))
    elif event.event_type == EventType.MODEL_RESPONSE:
        return str(event.payload.get("content", ""))
    elif event.event_type == EventType.TOOL_RESULT:
        output = str(event.payload.get("output", ""))
        tool_name = str(event.payload.get("tool_name", ""))
        return f"[{tool_name}] {output}"[:1000]
    return ""


def fire_and_forget_index(indexer: EventIndexerPort, event: AgentEvent) -> None:
    """在后台异步触发事件索引，不阻塞调用方；失败只记录日志。"""

    async def _task() -> None:
        try:
            await indexer.index(event)
        except Exception:
            LOGGER.warning(
                "ES 事件索引失败，跳过",
                extra={
                    "event_type": event.event_type,
                    "sequence": event.sequence,
                },
                exc_info=True,
            )

    asyncio.create_task(_task())
