"""PostgresAgentRepository：基于 asyncpg 实现 AgentRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection 而非 Pool，由 UnitOfWork 统一管理事务。
- 不引入任何 ORM。
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.agent import Agent, AgentStatus, AgentVersion

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_AGENT_SELECT = _load_sql("agent_select.sql")
_SQL_AGENT_LIST = _load_sql("agent_list.sql")
_SQL_AGENT_INSERT = _load_sql("agent_insert.sql")
_SQL_VERSION_SELECT = _load_sql("agent_version_select.sql")
_SQL_VERSION_LIST = _load_sql("agent_version_list.sql")
_SQL_VERSION_INSERT = _load_sql("agent_version_insert.sql")


def _utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_agent(row: asyncpg.Record) -> Agent:
    return Agent(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        name=str(row["name"]),
        slug=str(row["slug"]),
        description=str(row["description"]),
        status=AgentStatus(row["status"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
        updated_at=_utc(row["updated_at"]) or datetime.now(UTC),
    )


def _row_to_version(row: asyncpg.Record) -> AgentVersion:
    raw_mc: Any = row["model_config"]
    mc: dict[str, Any] = json.loads(raw_mc) if isinstance(raw_mc, str) else (raw_mc or {})
    return AgentVersion(
        id=uuid.UUID(str(row["id"])),
        agent_id=uuid.UUID(str(row["agent_id"])),
        tenant_id=str(row["tenant_id"]),
        version_number=int(row["version_number"]),
        instructions=str(row["instructions"]),
        model_config=mc,
        tool_names=tuple(row["tool_names"] or []),
        skill_names=tuple(row["skill_names"] or []),
        published=bool(row["published"]),
        created_at=_utc(row["created_at"]) or datetime.now(UTC),
    )


class PostgresAgentRepository:
    """asyncpg 实现的 AgentRepository。接受 Connection，由 UnitOfWork 管理事务。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get_agent(self, agent_id: uuid.UUID, tenant_id: str) -> Agent | None:
        row = await self._conn.fetchrow(_SQL_AGENT_SELECT, agent_id, tenant_id)
        return _row_to_agent(row) if row else None

    async def save_agent(self, agent: Agent) -> None:
        """新增或更新 Agent（幂等）。同租户内 slug 冲突时 DB 层抛出 UniqueViolationError。"""
        await self._conn.fetchrow(
            _SQL_AGENT_INSERT,
            agent.id,
            agent.tenant_id,
            agent.name,
            agent.slug,
            agent.description,
            agent.status.value,
            agent.created_at,
            agent.updated_at,
        )

    async def list_agents(
        self,
        *,
        tenant_id: str,
        status: AgentStatus | None = None,
    ) -> list[Agent]:
        rows = await self._conn.fetch(
            _SQL_AGENT_LIST,
            tenant_id,
            status.value if status else None,
        )
        return [_row_to_agent(r) for r in rows]

    async def get_version(self, version_id: uuid.UUID, tenant_id: str) -> AgentVersion | None:
        row = await self._conn.fetchrow(_SQL_VERSION_SELECT, version_id, tenant_id)
        return _row_to_version(row) if row else None

    async def save_version(self, version: AgentVersion) -> None:
        """新增或更新 AgentVersion（幂等）。version_number 在 agent 内唯一，冲突时 DB 层报错。"""
        await self._conn.fetchrow(
            _SQL_VERSION_INSERT,
            version.id,
            version.agent_id,
            version.tenant_id,
            version.version_number,
            version.instructions,
            json.dumps(version.model_config, ensure_ascii=False),
            list(version.tool_names),
            list(version.skill_names),
            version.published,
            version.created_at,
        )

    async def list_versions(
        self,
        agent_id: uuid.UUID,
        tenant_id: str,
    ) -> list[AgentVersion]:
        rows = await self._conn.fetch(_SQL_VERSION_LIST, agent_id, tenant_id)
        return [_row_to_version(r) for r in rows]
