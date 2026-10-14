"""PostgresSettingsRepository：基于 asyncpg 实现 SettingsRepository Port。

规则：
- 所有 SQL 从 sql/ 目录加载，禁止在 Python 中硬编码 SQL。
- 接受 Connection 而非 Pool，由 UnitOfWork 统一管理事务。
- 乐观并发通过 settings_upsert.sql 的版本条件实现：版本不匹配时无返回行，
  由本类转换为 OptimisticLockError；审计写入与设置写入在同一事务内完成。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]

from agentos.domain.errors import OptimisticLockError
from agentos.domain.setting import SettingRecord

_SQL_DIR = Path(__file__).parent / "sql"


def _load_sql(name: str) -> str:
    return (_SQL_DIR / name).read_text(encoding="utf-8")


_SQL_SELECT = _load_sql("settings_select.sql")
_SQL_SELECT_FOR_UPDATE = _load_sql("settings_select_for_update.sql")
_SQL_LIST_BY_TENANT = _load_sql("settings_list_by_tenant.sql")
_SQL_UPSERT = _load_sql("settings_upsert.sql")
_SQL_AUDIT_INSERT = _load_sql("settings_audit_insert.sql")


def _decode_value(raw: Any) -> Any:
    """asyncpg 默认把 jsonb 返回为文本，这里统一编码为 Python 对象。"""
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def _row_to_record(row: asyncpg.Record) -> SettingRecord:
    return SettingRecord(
        tenant_id=str(row["tenant_id"]),
        key=str(row["key"]),
        value=_decode_value(row["value"]),
        version=int(row["version"]),
        updated_by=str(row["updated_by"]),
    )


class PostgresSettingsRepository:
    """asyncpg 实现的 SettingsRepository；由 UnitOfWork 注入事务内 Connection。"""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def get(self, tenant_id: str, key: str) -> SettingRecord | None:
        row = await self._conn.fetchrow(_SQL_SELECT, tenant_id, key)
        return _row_to_record(row) if row else None

    async def list_by_tenant(self, tenant_id: str) -> list[SettingRecord]:
        rows = await self._conn.fetch(_SQL_LIST_BY_TENANT, tenant_id)
        return [_row_to_record(row) for row in rows]

    async def upsert(
        self,
        *,
        tenant_id: str,
        key: str,
        value: Any,
        actor: str,
        expected_version: int | None,
    ) -> SettingRecord:
        """写入设置并追加审计；expected_version 不匹配时抛 OptimisticLockError。

        upsert 与审计在同一事务内完成：任一步失败都整体回滚，避免「设置已改但
        无审计」或「有审计但设置未改」的不一致。
        """
        previous = await self._conn.fetchrow(_SQL_SELECT_FOR_UPDATE, tenant_id, key)
        old_value = _decode_value(previous["value"]) if previous else None

        row = await self._conn.fetchrow(
            _SQL_UPSERT,
            tenant_id,
            key,
            json.dumps(value, ensure_ascii=False),
            actor,
            expected_version,
        )
        if row is None:
            raise OptimisticLockError("Setting", f"{tenant_id}:{key}")

        record = _row_to_record(row)
        await self._conn.execute(
            _SQL_AUDIT_INSERT,
            tenant_id,
            key,
            json.dumps(old_value, ensure_ascii=False) if old_value is not None else None,
            json.dumps(value, ensure_ascii=False),
            actor,
            record.version,
        )
        return record
