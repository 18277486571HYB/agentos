"""ContextRetrieverPort：从历史事件流中检索语义相关事件的抽象接口。

规则：只依赖 stdlib 和 Domain 类型；禁止引入任何搜索引擎客户端或框架依赖。
Infrastructure 层负责提供具体实现（Elasticsearch 混合检索 + BM25 降级 + 重排）。
"""

from __future__ import annotations

import uuid
from typing import Protocol, runtime_checkable

from agentos.domain.event import AgentEvent


class ContextRetrieverError(Exception):
    """检索服务失败时抛出的应用层错误。"""


@runtime_checkable
class ContextRetrieverPort(Protocol):
    """从 session 历史事件中按语义相关性检索事件的 Port 接口。

    实现方负责向量检索 + BM25 + 重排的全部细节；Embedding 不可用时可降级为
    BM25-only 检索。调用方只关心：给定 query 和 session，返回最相关的 top_k 条事件。
    """

    async def retrieve(
        self,
        *,
        query: str,
        session_id: uuid.UUID,
        tenant_id: str,
        max_sequence: int,
        top_k: int,
        min_sequence: int | None = None,
    ) -> list[AgentEvent]:
        """检索与 query 最相关的历史事件。

        只检索 ``min_sequence < sequence <= max_sequence`` 的事件。上界是
        中间窗口的末尾，下界是最近一次 CONTEXT_COMPACTED 的序号：摘要已经
        覆盖的历史不能再以原文形式召回，否则同一段内容会在上下文里占两份。
        ``min_sequence=None`` 表示没有摘要边界；``max_sequence=0`` 时跳过
        检索，直接返回空列表。
        返回结果按原始 sequence 升序排列，便于 ContextEngine 按时间顺序拼接。
        - 检索服务不可用时抛出 ContextRetrieverError。
        """
        ...
