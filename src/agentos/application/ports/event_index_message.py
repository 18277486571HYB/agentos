"""事件索引消息的无框架序列化契约。"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from agentos.domain.event import AgentEvent
from agentos.domain.trace_context import current_trace_id


@dataclass(frozen=True, slots=True)
class EventIndexMessage:
    """通知索引消费者从 PostgreSQL 重载一条可检索事件。"""

    event_id: uuid.UUID
    tenant_id: str
    schema_version: int = 1
    created_at: datetime | None = None
    trace_id: str | None = None

    @classmethod
    def from_event(
        cls,
        event: AgentEvent,
        *,
        trace_id: str | None = None,
    ) -> EventIndexMessage:
        """从已持久化事件构造消息；生命周期事件不允许进入索引队列。"""
        if event.sequence is None:
            raise ValueError("事件必须先持久化并获得 sequence 才能建立索引消息")
        if event.event_type.value not in {
            "user_message",
            "model_response",
            "tool_result",
            "tool_error",
            "context_compacted",
        }:
            raise ValueError(f"事件类型 {event.event_type.value} 不允许建立索引消息")
        return cls(
            event_id=event.id,
            tenant_id=event.tenant_id,
            created_at=datetime.now(UTC),
            trace_id=trace_id if trace_id is not None else current_trace_id(),
        )

    @property
    def idempotency_key(self) -> str:
        """事件索引消息的稳定幂等键。"""
        return f"index-event:{self.event_id}"

    def to_bytes(self) -> bytes:
        """序列化为 JSON bytes，供 Outbox 和 RabbitMQ 使用。"""
        body: dict[str, Any] = {
            "event_id": str(self.event_id),
            "tenant_id": self.tenant_id,
            "schema_version": self.schema_version,
            "created_at": (self.created_at or datetime.now(UTC)).isoformat(),
        }
        if self.trace_id:
            body["trace_id"] = self.trace_id
        return json.dumps(body, ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_bytes(cls, data: bytes) -> EventIndexMessage:
        """反序列化消息并校验版本和租户边界。"""
        try:
            raw: dict[str, Any] = json.loads(data.decode("utf-8"))
            version = int(raw.get("schema_version", 1))
            if version > 1:
                raise ValueError(f"事件索引消息版本 {version} 超出当前支持版本 1")
            event_id = uuid.UUID(str(raw["event_id"]))
            tenant_id = str(raw["tenant_id"])
            if not tenant_id.strip():
                raise ValueError("事件索引消息缺少 tenant_id")
            created_at_raw = raw.get("created_at")
            created_at = datetime.fromisoformat(created_at_raw) if created_at_raw else None
            raw_trace_id = raw.get("trace_id")
            trace_id = str(raw_trace_id) if isinstance(raw_trace_id, str) and raw_trace_id else None
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("事件索引消息格式无效") from exc
        return cls(
            event_id=event_id,
            tenant_id=tenant_id,
            schema_version=version,
            created_at=created_at,
            trace_id=trace_id,
        )
