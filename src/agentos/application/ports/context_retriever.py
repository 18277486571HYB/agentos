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
    ) -> list[AgentEvent]:
        """检索与当前问题相关的完整会话历史事件。

        参数说明：
        - ``query``：当前用户问题或其语义检索文本；
        - ``session_id`` / ``tenant_id``：限定检索范围，防止跨会话或跨租户召回；
        - ``max_sequence``：只召回不晚于该事件序号的历史，避免读到未来事件；
        - ``top_k``：重排后最多返回的相关事件数量。

        返回结果按原始 sequence 升序排列，便于上下文引擎按时间顺序合并；
        检索服务不可用时抛出 ``ContextRetrieverError``。
        """
        ...
