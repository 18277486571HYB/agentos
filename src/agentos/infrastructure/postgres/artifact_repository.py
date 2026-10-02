"""PostgresArtifactRepository：基于 asyncpg 实现 ArtifactRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.artifact import Artifact, ArtifactStatus, ArtifactType

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("artifact_select.sql")
_SQL_INSERT = _load_sql("artifact_insert.sql")
_SQL_LIST = _load_sql("artifact_list.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_artifact(row: asyncpg.Record) -> Artifact:
    raw_meta: Any = row["metadata"]
    meta: dict[str, Any] = json.loads(raw_meta) if isinstance(raw_meta, str) else (raw_meta or {})
    step_id_raw = row["step_id"]
    return Artifact(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        task_id=uuid.UUID(str(row["task_id"])),
        run_id=uuid.UUID(str(row["run_id"])),
        step_id=uuid.UUID(str(step_id_raw)) if step_id_raw else None,
        artifact_type=ArtifactType(row["artifact_type"]),
        display_name=str(row["display_name"]),
        storage_uri=str(row["storage_uri"]),
        mime_type=str(row["mime_type"]),
        size_bytes=int(row["size_bytes"]),
        status=ArtifactStatus(row["status"]),
        metadata=meta,
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
    )


class PostgresArtifactRepository:
    """asyncpg 实现的 ArtifactRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, artifact_id: uuid.UUID, tenant_id: str) -> Artifact | None:
        row = await self._conn.fetchrow(_SQL_SELECT, artifact_id, tenant_id)
        return _row_to_artifact(row) if row else None

    async def save(self, artifact: Artifact) -> None:
        """新增或更新 Artifact（幂等）。"""
        await self._conn.fetchrow(
            _SQL_INSERT,
            artifact.id,
            artifact.tenant_id,
            artifact.task_id,
            artifact.run_id,
            artifact.step_id,
            artifact.artifact_type.value,
            artifact.display_name,
            artifact.storage_uri,
            artifact.mime_type,
            artifact.size_bytes,
            artifact.status.value,
            json.dumps(artifact.metadata, ensure_ascii=False),
            artifact.created_at,
            artifact.updated_at,
        )

    async def list_by_task(
        self,
        task_id: uuid.UUID,
        tenant_id: str,
    ) -> list[Artifact]:
        rows = await self._conn.fetch(_SQL_LIST, task_id, tenant_id)
        return [_row_to_artifact(r) for r in rows]
