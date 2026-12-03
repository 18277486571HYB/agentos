"""PostgreSQL 授权快照仓储。"""

from __future__ import annotations

import json
from datetime import UTC
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.authorization_snapshot import (
    AuthorizationSnapshotState,
    AuthorizationSnapshotSubject,
)

_SQL_DIR = Path(__file__).parent / "sql"
_SQL_STATE = (_SQL_DIR / "authorization_snapshot_state.sql").read_text(encoding="utf-8")
_SQL_AUTHORIZED = (_SQL_DIR / "authorization_snapshot_authorized.sql").read_text(encoding="utf-8")
_SQL_DELETE_GRANTS = (_SQL_DIR / "authorization_snapshot_delete_grants.sql").read_text(
    encoding="utf-8"
)
_SQL_INSERT_GRANTS = (_SQL_DIR / "authorization_snapshot_insert_grants.sql").read_text(
    encoding="utf-8"
)
_SQL_UPSERT_STATE = (_SQL_DIR / "authorization_snapshot_upsert_state.sql").read_text(
    encoding="utf-8"
)
_SQL_ALL_GRANTS = (_SQL_DIR / "authorization_snapshot_all_grants.sql").read_text(encoding="utf-8")
_SQL_DELETE_SUBJECTS = (_SQL_DIR / "authorization_snapshot_delete_subjects.sql").read_text(
    encoding="utf-8"
)
_SQL_DELETE_SUBJECT_DEPTS = (
    _SQL_DIR / "authorization_snapshot_delete_subject_depts.sql"
).read_text(encoding="utf-8")
_SQL_INSERT_SUBJECTS = (_SQL_DIR / "authorization_snapshot_insert_subjects.sql").read_text(
    encoding="utf-8"
)
_SQL_INSERT_SUBJECT_DEPTS = (
    _SQL_DIR / "authorization_snapshot_insert_subject_depts.sql"
).read_text(encoding="utf-8")
_SQL_ALL_SUBJECTS = (_SQL_DIR / "authorization_snapshot_all_subjects.sql").read_text(
    encoding="utf-8"
)
_SQL_SUBJECT = (_SQL_DIR / "authorization_snapshot_subject.sql").read_text(encoding="utf-8")
_SQL_USER_GRANTS = (_SQL_DIR / "authorization_snapshot_user_grants.sql").read_text(encoding="utf-8")
_SQL_DELETE_SUBJECT_ROLES = (
    _SQL_DIR / "authorization_snapshot_delete_subject_roles.sql"
).read_text(encoding="utf-8")
_SQL_INSERT_SUBJECT_ROLES = (
    _SQL_DIR / "authorization_snapshot_insert_subject_roles.sql"
).read_text(encoding="utf-8")


class PostgresAuthorizationSnapshotRepository:
    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def state(self, tenant_id: str, system_code: str) -> AuthorizationSnapshotState | None:
        row = await self._conn.fetchrow(_SQL_STATE, tenant_id, system_code)
        if row is None:
            return None
        synced_at = row["synced_at"]
        if synced_at.tzinfo is None:
            synced_at = synced_at.replace(tzinfo=UTC)
        return AuthorizationSnapshotState(
            tenant_id=str(row["tenant_id"]),
            system_code=str(row["system_code"]),
            version=int(row["version"]),
            synced_at=synced_at,
            status=str(row["status"]),
        )

    async def authorized_permissions(
        self,
        tenant_id: str,
        user_id: str,
        permission_codes: list[str],
        system_code: str,
    ) -> set[str]:
        if not permission_codes:
            return set()
        rows = await self._conn.fetch(
            _SQL_AUTHORIZED,
            tenant_id,
            user_id,
            permission_codes,
            system_code,
        )
        return {str(row["permission_code"]) for row in rows}

    async def all_grants(
        self,
        tenant_id: str,
        system_code: str,
    ) -> list[tuple[str, str]]:
        """读取当前版本的完整授权行（回填进程内缓存用）。"""
        rows = await self._conn.fetch(_SQL_ALL_GRANTS, tenant_id, system_code)
        return [(str(row["user_id"]), str(row["permission_code"])) for row in rows]

    async def all_subjects(
        self,
        tenant_id: str,
        system_code: str,
    ) -> list[AuthorizationSnapshotSubject]:
        rows = await self._conn.fetch(_SQL_ALL_SUBJECTS, tenant_id, system_code)
        return [_row_to_subject(row) for row in rows]

    async def subject(
        self,
        tenant_id: str,
        system_code: str,
        user_id: str,
    ) -> AuthorizationSnapshotSubject | None:
        row = await self._conn.fetchrow(_SQL_SUBJECT, tenant_id, system_code, user_id)
        return None if row is None else _row_to_subject(row)

    async def user_permissions(
        self,
        tenant_id: str,
        system_code: str,
        user_id: str,
    ) -> set[str]:
        """读取单个账号在当前 READY 版本下的全部权限码（执行闸回库构造上下文用）。"""
        rows = await self._conn.fetch(_SQL_USER_GRANTS, tenant_id, system_code, user_id)
        return {str(row["permission_code"]) for row in rows}

    async def replace_snapshot(
        self,
        tenant_id: str,
        system_code: str,
        version: int,
        grants: list[tuple[str, str]],
        subjects: list[AuthorizationSnapshotSubject],
    ) -> None:
        """替换租户在该系统下的授权行与版本号。

        拆成多条语句执行：asyncpg 带参数时走 prepared statement，不支持一次
        提交多条 SQL（会抛 "cannot insert multiple commands"）。原子性由调用方
        的 UnitOfWork 事务保证，这里不再自开事务。
        """
        payload = json.dumps(
            [{"user_id": user_id, "permission_code": permission} for user_id, permission in grants],
            ensure_ascii=False,
        )
        subject_payload = json.dumps(
            [
                {
                    "user_id": subject.user_id,
                    "dept_id": subject.dept_id,
                    "unrestricted": subject.unrestricted,
                    "include_self": subject.include_self,
                    "dept_ids": list(subject.dept_ids),
                    "role_codes": list(subject.role_codes),
                }
                for subject in subjects
            ],
            ensure_ascii=False,
        )
        await self._conn.execute(_SQL_DELETE_GRANTS, tenant_id, system_code)
        await self._conn.execute(_SQL_DELETE_SUBJECTS, tenant_id, system_code)
        await self._conn.execute(_SQL_DELETE_SUBJECT_DEPTS, tenant_id, system_code)
        await self._conn.execute(_SQL_DELETE_SUBJECT_ROLES, tenant_id, system_code)
        await self._conn.execute(_SQL_INSERT_GRANTS, tenant_id, system_code, version, payload)
        await self._conn.execute(
            _SQL_INSERT_SUBJECTS, tenant_id, system_code, version, subject_payload
        )
        await self._conn.execute(
            _SQL_INSERT_SUBJECT_DEPTS, tenant_id, system_code, version, subject_payload
        )
        await self._conn.execute(
            _SQL_INSERT_SUBJECT_ROLES, tenant_id, system_code, version, subject_payload
        )
        await self._conn.execute(_SQL_UPSERT_STATE, tenant_id, system_code, version)


def _row_to_subject(row: asyncpg.Record) -> AuthorizationSnapshotSubject:
    """将查询行转换为领域对象。"""
    dept_id = row["dept_id"]
    return AuthorizationSnapshotSubject(
        user_id=str(row["user_id"]),
        dept_id=None if dept_id is None else str(dept_id),
        unrestricted=bool(row["unrestricted"]),
        include_self=bool(row["include_self"]),
        dept_ids=tuple(str(dept) for dept in row["dept_ids"]),
        role_codes=tuple(str(code) for code in row["role_codes"]),
    )
