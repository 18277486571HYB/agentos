"""PostgresCredentialRepository：基于 asyncpg 实现租户加密托管凭证仓储。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.sandbox import (
    CredentialInjectionMode,
    CredentialStatus,
    TenantCredential,
)

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_UPSERT = _load_sql("credential_upsert.sql")
_SQL_GET_BY_NAME = _load_sql("credential_get_by_name.sql")
_SQL_GET_BY_ID = _load_sql("credential_get_by_id.sql")
_SQL_LIST_BY_TENANT = _load_sql("credential_list_by_tenant.sql")
_SQL_REVOKE = _load_sql("credential_revoke.sql")


def _utc(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(UTC)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt


def _row_to_credential(row: asyncpg.Record) -> TenantCredential:
    return TenantCredential(
        id=uuid.UUID(str(row["id"])),
        tenant_id=str(row["tenant_id"]),
        name=str(row["name"]),
        description=str(row["description"] or ""),
        allowed_hosts=tuple(str(h) for h in (row["allowed_hosts"] or ())),
        injection_mode=CredentialInjectionMode(str(row["injection_mode"])),
        header_name=str(row["header_name"]),
        ciphertext=bytes(row["ciphertext"]),
        nonce=bytes(row["nonce"]),
        wrapped_dek=bytes(row["wrapped_dek"]),
        dek_nonce=bytes(row["dek_nonce"]),
        key_version=int(row["key_version"]),
        status=CredentialStatus(str(row["status"])),
        created_by=str(row["created_by"] or ""),
        created_at=_utc(row["created_at"]),
        updated_at=_utc(row["updated_at"]),
    )


class PostgresCredentialRepository:
    """绑定当前事务连接的 CredentialRepository 实现。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def upsert(self, credential: TenantCredential) -> TenantCredential:
        row = await self._conn.fetchrow(
            _SQL_UPSERT,
            credential.id,
            credential.tenant_id,
            credential.name,
            credential.description,
            list(credential.allowed_hosts),
            credential.injection_mode.value,
            credential.header_name,
            credential.ciphertext,
            credential.nonce,
            credential.wrapped_dek,
            credential.dek_nonce,
            credential.key_version,
            credential.status.value,
            credential.created_by,
            credential.created_at,
            credential.updated_at,
        )
        assert row is not None
        return _row_to_credential(row)

    async def get_by_name(self, tenant_id: str, name: str) -> TenantCredential | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_NAME, tenant_id, name)
        return _row_to_credential(row) if row is not None else None

    async def get_by_id(self, credential_id: uuid.UUID, tenant_id: str) -> TenantCredential | None:
        row = await self._conn.fetchrow(_SQL_GET_BY_ID, credential_id, tenant_id)
        return _row_to_credential(row) if row is not None else None

    async def list_by_tenant(
        self, tenant_id: str, *, include_revoked: bool = False
    ) -> list[TenantCredential]:
        rows = await self._conn.fetch(_SQL_LIST_BY_TENANT, tenant_id, include_revoked)
        return [_row_to_credential(row) for row in rows]

    async def revoke(
        self, credential_id: uuid.UUID, tenant_id: str, *, updated_at: datetime
    ) -> bool:
        result = await self._conn.execute(_SQL_REVOKE, credential_id, tenant_id, updated_at)
        return str(result) == "UPDATE 1"
