"""Event Chain / Chunk Chain 的链式读取：ES 优先，PG 兜底一次。

读取顺序：
1. 从 ES 读锚点文档（``event:{event_id}`` 或 ``chunk:{chunk_id}``）。
2. 沿 prev/next 指针逐跳读取；ES 缺节点时记录 gap。
3. 只有锚点缺失或出现 gap 时才进入 PG 兜底：在同一个租户事务内按
   EventNavigation / EventChunk 仓库补齐（每次 get_chain 至多一次兜底）。

约束：
- 租户与 Session 在 ES 文档和 PG 仓库两侧都强制校验，不跨租户/会话读取；
- Chunk Chain 不跨来源事件（PG SQL 与 ES 文档校验双重约束）；
- 返回节点数、单次 Token 总量都有上限，超出标记 truncated。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from agentos.domain.event_content import extract_event_content
from agentos.domain.model_history import estimate_tokens
from agentos.domain.ports import NavigationWalkDirection, UnitOfWork

LOGGER = logging.getLogger(__name__)

_MAX_NODES = 20
_MAX_CONTENT_TOKENS = 1200
_DIRECTIONS = {"prev", "next", "both"}


@dataclass(frozen=True, slots=True)
class ChainNode:
    """链上一个可读节点（Chunk 或原始事件）。"""

    node_id: uuid.UUID
    doc_type: str
    event_id: uuid.UUID
    source_sequence: int
    event_type: str
    content: str
    chunk_index: int | None = None
    prev_node_id: uuid.UUID | None = None
    next_node_id: uuid.UUID | None = None
    start_offset: int | None = None
    end_offset: int | None = None


@dataclass(slots=True)
class ChainResult:
    chain_type: str
    direction: str
    anchor: ChainNode | None
    nodes: list[ChainNode] = field(default_factory=list)
    truncated: bool = False
    gaps: list[str] = field(default_factory=list)
    fallback_used: bool = False


def _uuid_or_none(value: Any) -> uuid.UUID | None:
    if not value:
        return None
    try:
        return uuid.UUID(str(value))
    except (TypeError, ValueError):
        return None


def _int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _excerpt(content: str, limit_tokens: int = _MAX_CONTENT_TOKENS) -> tuple[str, bool]:
    """按 Token 预算截断单节点正文，返回 (正文, 是否截断)。"""
    if estimate_tokens(content) <= limit_tokens:
        return content, False
    # 粗略按字符比例切；估算口径是保守上界，宁可少给。
    ratio = limit_tokens / max(estimate_tokens(content), 1)
    cut = max(1, int(len(content) * ratio))
    return content[:cut], True


class HistoryChainReader:
    """链式读取实现：es_client 与 UoW 工厂均由装配层注入。"""

    def __init__(
        self,
        es_client: Any,
        index_name: str,
        uow_factory: Callable[[], UnitOfWork],
        *,
        max_nodes: int = _MAX_NODES,
        max_tokens: int = 3000,
    ) -> None:
        self._es = es_client
        self._index = index_name
        self._uow_factory = uow_factory
        self._max_nodes = max_nodes
        self._max_tokens = max_tokens

    async def get_chain(
        self,
        *,
        chain_type: str,
        anchor_id: uuid.UUID,
        direction: str,
        steps: int,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> ChainResult:
        if chain_type not in {"event", "chunk"}:
            raise ValueError(f"不支持的 chain_type：{chain_type}")
        normalized = _normalize_direction(direction)
        if normalized not in _DIRECTIONS:
            raise ValueError(f"不支持的 direction：{direction}")
        steps = max(1, min(steps, self._max_nodes))
        if chain_type == "chunk":
            return await self._chunk_chain(
                anchor_id=anchor_id,
                direction=normalized,
                steps=steps,
                tenant_id=tenant_id,
                session_id=session_id,
            )
        return await self._event_chain(
            anchor_id=anchor_id,
            direction=normalized,
            steps=steps,
            tenant_id=tenant_id,
            session_id=session_id,
        )

    # ── Chunk Chain ──────────────────────────────────────────────────────

    async def _chunk_chain(
        self,
        *,
        anchor_id: uuid.UUID,
        direction: str,
        steps: int,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> ChainResult:
        result = ChainResult(chain_type="chunk", direction=direction, anchor=None)
        sources = await self._mget([f"chunk:{anchor_id}"])
        anchor = self._chunk_node(sources.get(f"chunk:{anchor_id}"), tenant_id, session_id)
        sides: dict[str, list[ChainNode]] = {"prev": [], "next": []}
        gaps: list[str] = []

        if anchor is not None:
            result.anchor = anchor
            for side in _sides(direction):
                nodes, side_gaps = await self._walk_chunk_es(
                    anchor=anchor,
                    side=side,
                    steps=steps,
                    tenant_id=tenant_id,
                    session_id=session_id,
                )
                sides[side] = nodes
                gaps.extend(side_gaps)

        if anchor is None or gaps:
            result.fallback_used = True
            await self._fill_chunk_from_pg(
                anchor_id=anchor_id,
                tenant_id=tenant_id,
                session_id=session_id,
                direction=direction,
                steps=steps,
                result=result,
                sides=sides,
                gaps=gaps,
            )

        if result.anchor is None:
            result.gaps = gaps or ["锚点 Chunk 不存在或不属于当前会话"]
            return result

        ordered = _assemble(sides["prev"], [result.anchor], sides["next"])
        result.gaps = gaps
        result.nodes, result.truncated = _apply_limits(
            ordered, max_nodes=self._max_nodes, max_tokens=self._max_tokens
        )
        return result

    async def _walk_chunk_es(
        self,
        *,
        anchor: ChainNode,
        side: str,
        steps: int,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> tuple[list[ChainNode], list[str]]:
        nodes: list[ChainNode] = []
        gaps: list[str] = []
        pointer = anchor.prev_node_id if side == "prev" else anchor.next_node_id
        for _ in range(steps):
            if pointer is None:
                break
            doc_id = f"chunk:{pointer}"
            sources = await self._mget([doc_id])
            node = self._chunk_node(sources.get(doc_id), tenant_id, session_id)
            if node is None:
                gaps.append(f"{side} 方向 Chunk 缺失：{pointer}")
                break
            nodes.append(node)
            pointer = node.prev_node_id if side == "prev" else node.next_node_id
        return nodes, gaps

    async def _fill_chunk_from_pg(
        self,
        *,
        anchor_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        direction: str,
        steps: int,
        result: ChainResult,
        sides: dict[str, list[ChainNode]],
        gaps: list[str],
    ) -> None:
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        try:
            with tenant_scope(tenant_id):
                async with uow as active:
                    if result.anchor is None:
                        anchor_chunk = await active.event_chunks.get_chunk(
                            tenant_id=tenant_id,
                            session_id=session_id,
                            chunk_id=anchor_id,
                        )
                        if anchor_chunk is not None:
                            result.anchor = _chunk_row_to_node(anchor_chunk)
                    if result.anchor is not None:
                        for side in _sides(direction):
                            if sides[side] and not gaps:
                                continue
                            rows = await active.event_chunks.walk(
                                tenant_id=tenant_id,
                                session_id=session_id,
                                anchor_chunk_id=anchor_id,
                                direction="prev" if side == "prev" else "next",
                                steps=steps,
                            )
                            sides[side] = [_chunk_row_to_node(row) for row in rows]
        except Exception:
            LOGGER.exception("Chunk Chain PG 兜底失败")
            gaps.append("PG 兜底读取失败")

    # ── Event Chain ──────────────────────────────────────────────────────

    async def _event_chain(
        self,
        *,
        anchor_id: uuid.UUID,
        direction: str,
        steps: int,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> ChainResult:
        result = ChainResult(chain_type="event", direction=direction, anchor=None)
        sources = await self._mget([f"event:{anchor_id}"])
        anchor = self._event_node(sources.get(f"event:{anchor_id}"), tenant_id, session_id)
        sides: dict[str, list[ChainNode]] = {"prev": [], "next": []}
        gaps: list[str] = []

        needs_next_verify = False
        if anchor is not None:
            result.anchor = anchor
            for side in _sides(direction):
                nodes, side_gaps = await self._walk_event_es(
                    anchor=anchor,
                    side=side,
                    steps=steps,
                    tenant_id=tenant_id,
                    session_id=session_id,
                )
                sides[side] = nodes
                gaps.extend(side_gaps)
                # ES 文档在事件写入当时生成，后续新事件追加不会回写旧文档的
                # next_event_id；因此向后未走满步数且未显式报 gap 时，必须以
                # PG 权威导航表复核是否真的到达链尾，避免静默截断。
                if side == "next" and len(nodes) < steps and not side_gaps:
                    needs_next_verify = True

        # 长事件的 ES 文档是 chunk 而非 event，天然缺锚点：直接走 PG 兜底。
        if anchor is None or gaps or needs_next_verify:
            result.fallback_used = True
            await self._fill_event_from_pg(
                anchor_id=anchor_id,
                tenant_id=tenant_id,
                session_id=session_id,
                direction=direction,
                steps=steps,
                result=result,
                sides=sides,
                gaps=gaps,
            )

        if result.anchor is None:
            result.gaps = gaps or ["锚点事件不存在或不属于当前会话"]
            return result

        ordered = _assemble(sides["prev"], [result.anchor], sides["next"])
        result.gaps = gaps
        result.nodes, result.truncated = _apply_limits(
            ordered, max_nodes=self._max_nodes, max_tokens=self._max_tokens
        )
        return result

    async def _walk_event_es(
        self,
        *,
        anchor: ChainNode,
        side: str,
        steps: int,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> tuple[list[ChainNode], list[str]]:
        nodes: list[ChainNode] = []
        gaps: list[str] = []
        pointer = anchor.prev_node_id if side == "prev" else anchor.next_node_id
        for _ in range(steps):
            if pointer is None:
                break
            doc_id = f"event:{pointer}"
            sources = await self._mget([doc_id])
            node = self._event_node(sources.get(doc_id), tenant_id, session_id)
            if node is None:
                gaps.append(f"{side} 方向事件缺失：{pointer}")
                break
            nodes.append(node)
            pointer = node.prev_node_id if side == "prev" else node.next_node_id
        return nodes, gaps

    async def _fill_event_from_pg(
        self,
        *,
        anchor_id: uuid.UUID,
        tenant_id: str,
        session_id: uuid.UUID,
        direction: str,
        steps: int,
        result: ChainResult,
        sides: dict[str, list[ChainNode]],
        gaps: list[str],
    ) -> None:
        from agentos.infrastructure.postgres.tenant_context import tenant_scope

        uow = self._uow_factory()
        try:
            with tenant_scope(tenant_id):
                async with uow as active:
                    anchor_node = await active.event_navigation.get_node(
                        tenant_id=tenant_id,
                        session_id=session_id,
                        event_id=anchor_id,
                    )
                    side_nodes: dict[str, list[Any]] = {"prev": [], "next": []}
                    if anchor_node is not None:
                        for side in _sides(direction):
                            walk_direction: NavigationWalkDirection = (
                                "prev" if side == "prev" else "next"
                            )
                            side_nodes[side] = await active.event_navigation.walk(
                                tenant_id=tenant_id,
                                session_id=session_id,
                                anchor_event_id=anchor_id,
                                direction=walk_direction,
                                steps=steps,
                            )

                    events = []
                    if anchor_node is not None:
                        wanted = {
                            anchor_id,
                            *(node.event_id for side in side_nodes.values() for node in side),
                        }
                        # 一次会话读取覆盖锚点与所有链上节点，避免逐条查询。
                        start_sequence = anchor_node.sequence
                        prev_sequences = [node.sequence for node in side_nodes["prev"]]
                        if prev_sequences:
                            start_sequence = min(start_sequence, min(prev_sequences))
                        events = await active.events.load_session_events(
                            session_id,
                            tenant_id,
                            after_sequence=start_sequence - 1,
                        )
                        events = [event for event in events if event.id in wanted]
                    event_map = {event.id: event for event in events}

                    if anchor_node is not None and anchor_id in event_map:
                        result.anchor = _event_to_node(event_map[anchor_id], anchor_node)
                    for side in _sides(direction):
                        nodes: list[ChainNode] = []
                        for node_row in side_nodes[side]:
                            event = event_map.get(node_row.event_id)
                            if event is None:
                                gaps.append(f"{side} 方向事件缺失：{node_row.event_id}")
                                continue
                            nodes.append(_event_to_node(event, node_row))
                        sides[side] = nodes
        except Exception:
            LOGGER.exception("Event Chain PG 兜底失败")
            gaps.append("PG 兜底读取失败")

    # ── ES 文档解析 ──────────────────────────────────────────────────────

    async def _mget(self, doc_ids: list[str]) -> dict[str, dict[str, Any]]:
        if not doc_ids:
            return {}
        try:
            response = await self._es.mget(index=self._index, ids=doc_ids)
        except Exception as exc:
            LOGGER.warning("ES 链式读取失败，将走 PG 兜底：%s", exc)
            return {}
        found: dict[str, dict[str, Any]] = {}
        for doc in response.get("docs", []):
            if doc.get("found"):
                found[str(doc.get("_id"))] = doc.get("_source", {})
        return found

    @staticmethod
    def _chunk_node(
        source: dict[str, Any] | None,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> ChainNode | None:
        if not source or source.get("doc_type") != "chunk":
            return None
        if source.get("tenant_id") != tenant_id or source.get("session_id") != str(session_id):
            return None
        chunk_id = _uuid_or_none(source.get("chunk_id"))
        event_id = _uuid_or_none(source.get("event_id"))
        sequence = _int_or_none(source.get("source_sequence"))
        content = source.get("content")
        if chunk_id is None or event_id is None or sequence is None or not isinstance(content, str):
            return None
        return ChainNode(
            node_id=chunk_id,
            doc_type="chunk",
            event_id=event_id,
            source_sequence=sequence,
            event_type=str(source.get("event_type", "")),
            content=content,
            chunk_index=_int_or_none(source.get("chunk_index")),
            prev_node_id=_uuid_or_none(source.get("prev_chunk_id")),
            next_node_id=_uuid_or_none(source.get("next_chunk_id")),
            start_offset=_int_or_none(source.get("start_offset")),
            end_offset=_int_or_none(source.get("end_offset")),
        )

    @staticmethod
    def _event_node(
        source: dict[str, Any] | None,
        tenant_id: str,
        session_id: uuid.UUID,
    ) -> ChainNode | None:
        if not source or source.get("doc_type") != "event":
            return None
        if source.get("tenant_id") != tenant_id or source.get("session_id") != str(session_id):
            return None
        event_id = _uuid_or_none(source.get("event_id"))
        sequence = _int_or_none(source.get("source_sequence"))
        content = source.get("content")
        if event_id is None or sequence is None or not isinstance(content, str):
            return None
        return ChainNode(
            node_id=event_id,
            doc_type="event",
            event_id=event_id,
            source_sequence=sequence,
            event_type=str(source.get("event_type", "")),
            content=content,
            prev_node_id=_uuid_or_none(source.get("prev_event_id")),
            next_node_id=_uuid_or_none(source.get("next_event_id")),
            start_offset=_int_or_none(source.get("start_offset")),
            end_offset=_int_or_none(source.get("end_offset")),
        )


def _normalize_direction(direction: str) -> str:
    value = direction.strip().lower()
    if value in {"previous", "prev", "before"}:
        return "prev"
    if value in {"next", "after"}:
        return "next"
    if value == "both":
        return "both"
    return value


def _sides(direction: str) -> list[str]:
    if direction == "both":
        return ["prev", "next"]
    return [direction]


def _sort_key(node: ChainNode) -> tuple[int, int]:
    return (node.source_sequence, node.chunk_index or 0)


def _assemble(
    prev_nodes: list[ChainNode],
    anchor: list[ChainNode],
    next_nodes: list[ChainNode],
) -> list[ChainNode]:
    """prev / next 两侧统一按时间顺序（sequence, chunk_index）升序排列。"""
    return [
        *sorted(prev_nodes, key=_sort_key),
        *anchor,
        *sorted(next_nodes, key=_sort_key),
    ]


def _apply_limits(
    nodes: list[ChainNode],
    *,
    max_nodes: int,
    max_tokens: int,
) -> tuple[list[ChainNode], bool]:
    selected: list[ChainNode] = []
    budget = 0
    truncated = False
    for node in nodes:
        if len(selected) >= max_nodes:
            truncated = True
            break
        cost = estimate_tokens(node.content)
        if selected and budget + cost > max_tokens:
            truncated = True
            break
        selected.append(node)
        budget += cost
    return selected, truncated


def _chunk_row_to_node(chunk: Any) -> ChainNode:
    content, _ = _excerpt(chunk.content)
    return ChainNode(
        node_id=chunk.chunk_id,
        doc_type="chunk",
        event_id=chunk.source_event_id,
        source_sequence=chunk.source_event_sequence,
        event_type="",
        content=content,
        chunk_index=chunk.chunk_index,
        prev_node_id=chunk.prev_chunk_id,
        next_node_id=chunk.next_chunk_id,
        start_offset=chunk.start_offset,
        end_offset=chunk.end_offset,
    )


def _event_to_node(event: Any, navigation: Any) -> ChainNode:
    content, _ = _excerpt(extract_event_content(event))
    return ChainNode(
        node_id=event.id,
        doc_type="event",
        event_id=event.id,
        source_sequence=event.sequence or 0,
        event_type=event.event_type.value,
        content=content,
        prev_node_id=navigation.prev_event_id,
        next_node_id=navigation.next_event_id,
    )
