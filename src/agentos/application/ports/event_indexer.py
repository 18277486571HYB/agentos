"""EventIndexerPort：将 AgentEvent 异步索引到搜索引擎的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何搜索引擎客户端或框架依赖。
Infrastructure 层负责提供具体实现（Elasticsearch 等）。
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from agentos.domain.event import AgentEvent


class EventIndexerError(Exception):
    """索引写入失败时抛出的应用层错误。"""


class EventIndexerUnavailableError(EventIndexerError):
    """索引依赖暂时不可用时抛出的错误，可由 Worker 降级处理。"""


# 参与上下文读模型的事件；无对话内容的生命周期事件不需要索引。
INDEXABLE_EVENT_TYPES = frozenset(
    {
        "user_message",
        "model_response",
        "tool_result",
        "tool_error",
        "context_compacted",
    }
)


@runtime_checkable
class EventIndexerPort(Protocol):
    """将 AgentEvent 写入搜索索引的 Port 接口。

    调用方通过 EventIndexMessage 和 Outbox 保证可靠投递；该 Port 负责将事件的文本字段和
    可用的向量幂等写入搜索索引。Embedding 暂时不可用时，允许写入 content-only 文档，
    供 BM25 关键词检索。
    """

    async def index(self, event: AgentEvent) -> None:
        """为单条事件建立搜索索引。

        - event.sequence 必须已赋值（已由 EventStore 写入）。
        - 非 INDEXABLE_EVENT_TYPES 的事件由实现方静默跳过。
        - 索引失败时抛出 EventIndexerError；调用方可选择记录日志后继续。
        """
        ...

    async def index_batch(self, events: list[AgentEvent]) -> None:
        """批量索引，供历史事件回填使用。

        顺序与输入一致；部分失败时实现方应尽量继续处理其余事件，
        最终抛出 EventIndexerError 并在 message 中说明失败数量。
        """
        ...
