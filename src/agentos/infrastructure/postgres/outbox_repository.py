"""PostgresOutboxRepository：基于 asyncpg 实现 OutboxPort。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- idempotency_key UNIQUE 约束保证同一消息在业务事务内不重复写入。
- 接受 Connection，由 UnitOfWork 统一管理事务（与业务数据同事务提交）。
- 投递 Worker 通过 claim lease 领取消息；发布完成或失败后必须带 lease token 更新状态。
- 不引入任何 ORM。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("outbox_insert.sql")
_SQL_CLAIM = _load_sql("outbox_claim.sql")
_SQL_MARK_DELIVERED = _load_sql("outbox_mark_delivered.sql")
_SQL_MARK_RETRY = _load_sql("outbox_mark_retry.sql")
_SQL_MARK_FAILED = _load_sql("outbox_mark_failed.sql")


@dataclass(frozen=True, slots=True)
class OutboxMessage:
    """已由 Relay 领取、可安全交给外部消息代理的 Outbox 消息。"""

    id: uuid.UUID
    topic: str
    payload: bytes
    idempotency_key: str
    tenant_id: str
    created_at: datetime
    attempt_count: int


def _utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_message(row: asyncpg.Record) -> OutboxMessage:
    return OutboxMessage(
        id=uuid.UUID(str(row["id"])),
        topic=str(row["topic"]),
        payload=bytes(row["payload"]),
        idempotency_key=str(row["idempotency_key"]),
        tenant_id=str(row["tenant_id"]),
        created_at=_utc(row["created_at"]),
        attempt_count=int(row["attempt_count"]),
    )


class PostgresOutboxRepository:
    """asyncpg 实现的 OutboxRepository。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def publish(
        self,
        topic: str,
        payload: bytes,
        *,
        idempotency_key: str,
        tenant_id: str,
    ) -> None:
        """将消息写入 outbox 表（与业务数据同事务），由投递 Worker 异步发出。"""
        await self._conn.execute(
            _SQL_INSERT,
            uuid.uuid4(),
            topic,
            payload,
            idempotency_key,
            tenant_id,
            datetime.now(UTC),
        )

    async def claim_pending(
        self,
        *,
        limit: int,
        lease_owner: str,
        lease_token: uuid.UUID,
        now: datetime,
        lease_expires_at: datetime,
    ) -> list[OutboxMessage]:
        """使用 SKIP LOCKED 原子领取一批待投递消息。"""
        rows = await self._conn.fetch(
            _SQL_CLAIM,
            limit,
            lease_owner,
            lease_token,
            now,
            lease_expires_at,
        )
        return [_row_to_message(row) for row in rows]

    async def mark_delivered(
        self,
        *,
        message_id: uuid.UUID,
        lease_owner: str,
        lease_token: uuid.UUID,
        delivered_at: datetime,
    ) -> bool:
        """仅允许当前领取者确认成功投递。"""
        result = await self._conn.execute(
            _SQL_MARK_DELIVERED,
            delivered_at,
            message_id,
            lease_owner,
            lease_token,
        )
        return str(result) == "UPDATE 1"

    async def mark_retry(
        self,
        *,
        message_id: uuid.UUID,
        lease_owner: str,
        lease_token: uuid.UUID,
        next_attempt_at: datetime,
        last_error: str,
    ) -> bool:
        """释放当前领取租约并安排下一次投递。"""
        result = await self._conn.execute(
            _SQL_MARK_RETRY,
            next_attempt_at,
            last_error,
            message_id,
            lease_owner,
            lease_token,
        )
        return str(result) == "UPDATE 1"

    async def mark_failed(
        self,
        *,
        message_id: uuid.UUID,
        lease_owner: str,
        lease_token: uuid.UUID,
        failed_at: datetime,
        failure_reason: str,
    ) -> bool:
        """将消息置为数据库 DLQ 终态并释放领取租约。"""
        result = await self._conn.execute(
            _SQL_MARK_FAILED,
            failed_at,
            failure_reason,
            message_id,
            lease_owner,
            lease_token,
        )
        return str(result) == "UPDATE 1"
