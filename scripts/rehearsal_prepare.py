"""拆库演练准备:建 agentos_rehearsal 并复制 agentos 全量数据。

只读源库,不写任何现有库。演练结束后可用 --cleanup 删除演练库。
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg

_REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO_ROOT / "src"))

from agentos.infrastructure.postgres.schema_loader import (  # noqa: E402
    load_schema_statements,
)

REHEARSAL_DB = "agentos_rehearsal"


def _with_db(dsn: str, db: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit((parts.scheme, parts.netloc, "/" + db, parts.query, parts.fragment))


async def prepare(shared_dsn: str) -> str:
    admin = await asyncpg.connect(shared_dsn)
    try:
        exists = await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", REHEARSAL_DB)
        if not exists:
            await admin.execute(f'CREATE DATABASE "{REHEARSAL_DB}"')
        print(f"演练源库就绪:{REHEARSAL_DB}")
    finally:
        await admin.close()

    rehearsal_dsn = _with_db(shared_dsn, REHEARSAL_DB)
    conn = await asyncpg.connect(rehearsal_dsn)
    try:
        for stmt in load_schema_statements():
            await conn.execute(stmt)
        print("schema 已建立")
    finally:
        await conn.close()

    await _copy_data(shared_dsn, rehearsal_dsn)
    return rehearsal_dsn


async def _copy_data(src_dsn: str, dst_dsn: str) -> None:
    src = await asyncpg.connect(src_dsn)
    dst = await asyncpg.connect(dst_dsn)
    try:
        # 只取普通表与分区父表；分区子表会被父表 COPY 自动覆盖，单独搬会重复。
        tables = await src.fetch(
            "SELECT c.relname AS table_name FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname='public' AND c.relkind IN ('r','p') "
            "AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid) "
            "ORDER BY 1"
        )
        for row in tables:
            table = row["table_name"]
            cols = [
                r["column_name"]
                for r in await src.fetch(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema='public' AND table_name=$1 ORDER BY ordinal_position",
                    table,
                )
            ]
            dst_cols = {
                r["column_name"]
                for r in await dst.fetch(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema='public' AND table_name=$1",
                    table,
                )
            }
            common = [c for c in cols if c in dst_cols]
            if not common:
                print(f"  跳过 {table}(无公共列)")
                continue
            rows = await src.fetch(f'SELECT * FROM "{table}"')
            if rows:
                records = [tuple(r[c] for c in common) for r in rows]
                await dst.copy_records_to_table(table, records=records, columns=common)
            n = await dst.fetchval(f'SELECT count(*) FROM "{table}"')
            flag = "OK" if n == len(rows) else "MISMATCH"
            print(f"  {table}: {len(rows)} -> {n} [{flag}]")
    finally:
        await src.close()
        await dst.close()


async def cleanup(shared_dsn: str) -> None:
    admin = await asyncpg.connect(shared_dsn)
    try:
        for db in (REHEARSAL_DB, "agentos_rh-a", "agentos_rh-b"):
            await admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = $1 AND pid <> pg_backend_pid()",
                db,
            )
            await admin.execute(f'DROP DATABASE IF EXISTS "{db}"')
            print(f"已删除 {db}")
    finally:
        await admin.close()


def main() -> int:
    import os

    try:
        from dotenv import load_dotenv

        load_dotenv(_REPO_ROOT / ".env", override=False)
    except ImportError:
        pass
    shared_dsn = os.environ["AGENTOS_DATABASE_URL"]
    if "--cleanup" in sys.argv:
        asyncio.run(cleanup(shared_dsn))
    else:
        asyncio.run(prepare(shared_dsn))
    return 0


if __name__ == "__main__":
    sys.exit(main())
