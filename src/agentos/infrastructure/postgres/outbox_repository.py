"""PostgresOutboxRepository：基于 asyncpg 实现 OutboxPort。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- idempotency_key UNIQUE 约束保证同一消息在业务事务内不重复写入。
- 接受 Connection，由 UnitOfWork 统一管理事务（与业务数据同事务提交）。
- 投递 Worker（步骤 6）负责读取并发送；此类只负责写入。
- 不引入任何 ORM。
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_INSERT = _load_sql("outbox_insert.sql")


class PostgresOutboxRepository:
    """asyncpg 实现的 OutboxPort。接受 Connection，由 UnitOfWork 管理事务。

    publish() 将消息与业务数据在同一事务内写入 outbox 表；
    idempotency_key 冲突时静默忽略（ON CONFLICT DO NOTHING），保证幂等。
    """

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
        """将消息写入 outbox 表（与业务数据同事务），由投递 Worker 异步发送。"""
        await self._conn.execute(
            _SQL_INSERT,
            uuid.uuid4(),
            topic,
            payload,
            idempotency_key,
            tenant_id,
            datetime.now(UTC),
        )
