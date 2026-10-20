"""把现有共享库按 tenant_id 拆分为全租户独立库。

用途：单库 → 全租户独立库的一次性数据搬迁。对每个出现的 tenant_id：
1. 用 TenantProvisioner 建库并初始化 schema（IF NOT EXISTS，幂等）；
2. 从共享库逐表读取该租户的行，写入对应租户库；
3. 逐表比对行数，任一表不一致即失败并中止（不静默丢数据）。

安全与约束：
- 只搬迁「带 tenant_id 列」的表；tenants 注册表留在控制库，同时把每个
  租户的 dsn 回写注册表，路由即可命中。
- 写入端使用会话级 app.tenant_id + BYPASSRLS 连接（搬迁需要跨租户视角）。
- 幂等：目标库可用 ON CONFLICT DO NOTHING 重跑；本脚本默认先清空目标库
  同名表的本批数据再插入（--truncate），避免重复残留。
- 不删除共享库任何数据（搬迁完成可人工确认后再清理）。

用法：
  python scripts/split_shared_db.py --template 'postgresql://u:p@h:5432/agentos_{tenant_id}'
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg  # type: ignore[import-untyped]

_REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO_ROOT / "src"))

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
LOGGER = logging.getLogger("split")


def redact_dsn(dsn: str) -> str:
    """DSN 脱敏：隐藏密码，供日志输出（URI 与 key=value 两种写法都支持）。"""
    if "://" not in dsn:
        # asyncpg 也接受 key=value 形式，密码不经过 URL 解析。
        return re.sub(r"(?i)(password\s*=\s*)('[^']*'|\S+)", r"\1***", dsn)
    parts = urlsplit(dsn)
    if parts.password is None:
        return dsn
    netloc = f"{parts.username}:***@{parts.hostname or ''}"
    if parts.port is not None:
        netloc += f":{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def _load_dotenv() -> None:
    env_file = _REPO_ROOT / ".env"
    if not env_file.exists():
        return
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(env_file, override=False)


# 需要搬迁的业务表（全部含 tenant_id 列）。agent_events / usage_records 已在
# 0008 转为分区表，父表搬迁即按 tenant_id 过滤后 INSERT（分区自动路由）。
_TENANT_TABLES = (
    "sessions",
    "tasks",
    "agent_runs",
    "agent_steps",
    "agent_events",
    "approvals",
    "artifacts",
    "usage_records",
    "operations",
    "outbox",
    "tool_registry",
    "plugins",
    "skills",
    "agent_settings",
    "agent_settings_audit",
)


async def _table_columns(conn: asyncpg.Connection, table: str) -> list[str]:  # type: ignore[type-arg]
    rows = await conn.fetch(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position",
        table,
    )
    return [str(r["column_name"]) for r in rows]


async def _migrate_table(
    source: asyncpg.Connection,  # type: ignore[type-arg]
    target: asyncpg.Connection,  # type: ignore[type-arg]
    table: str,
    tenant_id: str,
    *,
    truncate: bool,
) -> None:
    exists = await source.fetchval(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_name = $1)",
        table,
    )
    if not exists:
        LOGGER.info("  跳过（源库无此表）：%s", table)
        return
    source_columns = await _table_columns(source, table)
    target_columns = set(await _table_columns(target, table))
    if "tenant_id" not in source_columns:
        LOGGER.info("  跳过（无 tenant_id 列）：%s", table)
        return
    # 只搬两库共有的列：历史库可能残留新库已删除的旧列（如 sessions.agent_id），
    # 目标库没有该列，SELECT * 会让 copy 失败。
    columns = [c for c in source_columns if c in target_columns]
    dropped = [c for c in source_columns if c not in target_columns]
    if dropped:
        LOGGER.warning("  %s：目标库缺少源列，已跳过：%s", table, dropped)
    if "tenant_id" not in columns:
        LOGGER.info("  跳过（目标库无 tenant_id 列）：%s", table)
        return

    rows = await source.fetch(f'SELECT * FROM "{table}" WHERE tenant_id = $1', tenant_id)
    if not rows:
        LOGGER.info("  %s：0 行", table)
        return

    if truncate:
        # 只清目标库中该租户的行，避免误删他人数据。
        await target.execute(f'DELETE FROM "{table}" WHERE tenant_id = $1', tenant_id)

    # asyncpg copy 比逐行 INSERT 快得多；用 copy_records_to_table。
    records = [tuple(row[c] for c in columns) for row in rows]
    await target.copy_records_to_table(table, records=records, columns=columns)
    LOGGER.info("  %s：搬迁 %d 行（列 %d）", table, len(records), len(columns))

    target_count = await target.fetchval(
        f'SELECT count(*) FROM "{table}" WHERE tenant_id = $1', tenant_id
    )
    if target_count != len(records):
        raise RuntimeError(f"表 {table} 行数核对失败：源 {len(records)} vs 目标 {target_count}")
    # COPY 显式携带主键列，不经过序列；搬迁后必须把序列推到 max(id)，
    # 否则目标库后续 INSERT 会与已复制行撞主键。
    await _resync_sequences(target, table)


async def _resync_sequences(target: asyncpg.Connection, table: str) -> None:  # type: ignore[type-arg]
    """把目标库该表所有序列重置到当前列最大值（setval ... true，下次分配 max+1）。"""
    seqs = await target.fetch(
        """
        SELECT pg_get_serial_sequence($1, a.attname) AS seq, a.attname AS col
        FROM pg_attribute a
        WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped
          AND pg_get_serial_sequence($1, a.attname) IS NOT NULL
        """,
        f"public.{table}",
    )
    for row in seqs:
        seq, col = str(row["seq"]), str(row["col"])
        max_val = await target.fetchval(f'SELECT max("{col}") FROM "{table}"')
        if max_val is None:
            continue
        await target.execute(f"SELECT setval('{seq}', $1, true)", max_val)


async def _distinct_tenants(source: asyncpg.Connection) -> list[str]:  # type: ignore[type-arg]
    """枚举共享库中出现的全部 tenant_id（取 sessions 作为权威来源）。"""
    rows = await source.fetch("SELECT DISTINCT tenant_id FROM sessions ORDER BY tenant_id")
    return [str(r["tenant_id"]) for r in rows]


async def split(*, shared_dsn: str, admin_dsn: str, template: str, truncate: bool) -> int:
    from agentos.infrastructure.postgres.provisioner import TenantProvisioner

    provisioner = TenantProvisioner(template=template, admin_dsn=admin_dsn)
    source = await asyncpg.connect(shared_dsn)
    try:
        tenants = await _distinct_tenants(source)
        if not tenants:
            LOGGER.warning("共享库中没有可搬迁的租户（sessions 为空）")
            return 0
        LOGGER.info("待搬迁租户：%s", ", ".join(tenants))

        for tenant_id in tenants:
            LOGGER.info("租户 %s：", tenant_id)
            target_dsn = await provisioner.provision(tenant_id)
            target = await asyncpg.connect(target_dsn)
            try:
                # 搬迁账户需跨租户视角；目标库设 BYPASSRLS 由部署侧角色保证，
                # 本地超级用户天然不受 RLS 约束。
                for table in _TENANT_TABLES:
                    await _migrate_table(source, target, table, tenant_id, truncate=truncate)
            finally:
                await target.close()
            LOGGER.info("租户 %s 搬迁完成：%s", tenant_id, redact_dsn(target_dsn))

        # 回写注册表 dsn，使路由立即命中租户库。
        await _register_dsns(source, provisioner, tenants)
        return 0
    finally:
        await source.close()


async def _register_dsns(
    control: asyncpg.Connection,  # type: ignore[type-arg]
    provisioner: object,
    tenants: list[str],
) -> None:
    """把每个租户的 DSN 写入控制库 tenants 注册表（无行则插入，有则更新）。

    独立实现（不依赖 TenantManager）以保持脚本自足：直接 SQL 幂等 upsert。
    """
    dsn_for = provisioner.dsn_for  # type: ignore[attr-defined]
    for tenant_id in tenants:
        dsn = dsn_for(tenant_id)
        existing = await control.fetchval("SELECT id FROM tenants WHERE slug = $1", tenant_id)
        if existing is None:
            await control.execute(
                "INSERT INTO tenants (id, slug, name, status, dsn, created_at, updated_at) "
                "VALUES (gen_random_uuid(), $1, $1, 'active', $2, now(), now())",
                tenant_id,
                dsn,
            )
        else:
            await control.execute(
                "UPDATE tenants SET dsn = $2, updated_at = now() WHERE slug = $1",
                tenant_id,
                dsn,
            )
        LOGGER.info("注册表已登记：%s → %s", tenant_id, redact_dsn(dsn))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="共享库 → 全租户独立库搬迁")
    parser.add_argument("--shared-dsn", default="", help="共享库 DSN；缺省 AGENTOS_DATABASE_URL")
    parser.add_argument(
        "--admin-dsn",
        default="",
        help="建库用管理连接 DSN（须对 postgres 库可连接）；缺省同 shared-dsn",
    )
    parser.add_argument(
        "--template",
        default="",
        help="租户库 DSN 模板（含 {tenant_id}）；缺省 AGENTOS_TENANT_DATABASE_URL_TEMPLATE",
    )
    parser.add_argument(
        "--no-truncate",
        action="store_true",
        help="搬迁前不清空目标库本租户数据（默认会先清，保证幂等重跑）",
    )
    args = parser.parse_args(argv)

    _load_dotenv()
    shared_dsn = args.shared_dsn or os.environ.get("AGENTOS_DATABASE_URL", "")
    template = args.template or os.environ.get("AGENTOS_TENANT_DATABASE_URL_TEMPLATE", "")
    admin_dsn = args.admin_dsn or shared_dsn
    if not shared_dsn:
        LOGGER.error("缺少共享库 DSN：传 --shared-dsn 或设置 AGENTOS_DATABASE_URL")
        return 2
    if not template or "{tenant_id}" not in template:
        LOGGER.error("缺少或非法模板：传 --template 或设置 AGENTOS_TENANT_DATABASE_URL_TEMPLATE")
        return 2

    try:
        return asyncio.run(
            split(
                shared_dsn=shared_dsn,
                admin_dsn=admin_dsn,
                template=template,
                truncate=not args.no_truncate,
            )
        )
    except asyncpg.PostgresError as exc:
        LOGGER.error("搬迁数据库错误：%s", exc)
        return 1
    except RuntimeError as exc:
        LOGGER.error("搬迁失败：%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
