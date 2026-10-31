"""AgentOS Schema 版本化迁移工具。

背景：
- Alembic 曾被评估后移除（commit 7a6f622）：本项目无 ORM、SQL 全部维护在
  infrastructure/postgres/sql/ 下的 .sql 文件，引入 SQLAlchemy 元数据体系
  得不偿失。本脚本提供同等能力的轻量替代。
- 迁移文件是 migrations/versions/ 下的纯 .sql（NNNN_name.sql，NNNN 单调递增），
  可以包含 psql 元命令 \i（引用 sql/ 目录的共享 SQL）；脚本逐句拆分执行，
  不依赖 psql 安装。

用法：
  uv run python scripts/migrate.py status  [--dsn ...]   # 查看已应用/待应用版本
  uv run python scripts/migrate.py upgrade [--dsn ...]   # 应用所有待应用迁移
  uv run python scripts/migrate.py baseline [--dsn ...]  # 把既有库标记为基线
                                                        # 默认 latest：刚跑完
                                                        # schema.sql 的库就是全部
                                                        # 已知版本；旧库用 --version

--dsn 缺省读 AGENTOS_DATABASE_URL 环境变量（.env 由调用方或 dotenv 提供）。

安全规则：
- 每个迁移在独立事务中执行，失败即整体回滚该迁移并中止。
- 已应用的迁移绝不重复执行；版本记录与 DDL 在同一事务提交。
- baseline 只写版本表，不执行任何 DDL：给「已按 schema.sql 手工建好」的
  存量库补记版本起点。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import sys
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.schema_loader import (
    SchemaLoadError,
    expand_includes,
    split_statements,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
LOGGER = logging.getLogger("migrate")

_REPO_ROOT = Path(__file__).resolve().parents[1]
_VERSIONS_DIR = _REPO_ROOT / "migrations" / "versions"
_SQL_DIR = _REPO_ROOT / "src" / "agentos" / "infrastructure" / "postgres" / "sql"

_CREATE_VERSION_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

_VERSION_FILE_RE = re.compile(r"^(\d{4})_(.+)\.sql$")


class MigrationError(RuntimeError):
    """迁移执行失败或迁移文件非法。"""


def _load_dotenv() -> None:
    """加载仓库根 .env（不覆盖已设置的进程变量）。"""
    env_file = _REPO_ROOT / ".env"
    if not env_file.exists():
        return
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(env_file, override=False)


def discover_migrations() -> list[tuple[str, str, Path]]:
    """扫描 versions/ 目录，返回 (version, name, path) 升序列表。"""
    found: list[tuple[str, str, Path]] = []
    if not _VERSIONS_DIR.exists():
        raise MigrationError(f"迁移目录不存在：{_VERSIONS_DIR}")
    for entry in sorted(_VERSIONS_DIR.iterdir()):
        match = _VERSION_FILE_RE.match(entry.name)
        if match is None:
            continue  # 忽略 __pycache__ 等非迁移文件
        found.append((match.group(1), match.group(2), entry))
    versions = [v for v, _, _ in found]
    if len(set(versions)) != len(versions):
        raise MigrationError("migrations/versions/ 中存在重复版本号")
    if not found:
        raise MigrationError("migrations/versions/ 中没有任何 .sql 迁移文件")
    return found


def _expand_includes(sql_text: str, origin: Path) -> str:
    """展开 psql 风格的 \\i 引用（单一实现在 schema_loader）。"""
    try:
        return expand_includes(sql_text, origin)
    except SchemaLoadError as exc:
        raise MigrationError(str(exc)) from exc


async def _connect(dsn: str) -> asyncpg.Connection:  # type: ignore[type-arg]
    LOGGER.info("连接数据库")
    return await asyncpg.connect(dsn)


async def applied_versions(conn: asyncpg.Connection) -> set[str]:  # type: ignore[type-arg]
    exists = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_name = 'schema_migrations')"
    )
    if not exists:
        return set()
    rows = await conn.fetch("SELECT version FROM schema_migrations")
    return {str(row["version"]) for row in rows}


async def cmd_status(dsn: str) -> int:
    conn = await _connect(dsn)
    try:
        applied = await applied_versions(conn)
        LOGGER.info("已应用 %d 个版本", len(applied))
        for version, name, _ in discover_migrations():
            marker = "已应用" if version in applied else "待应用"
            LOGGER.info("  [%s] %s %s", marker, version, name)
        return 0
    finally:
        await conn.close()


async def _upgrade_single(dsn: str) -> int:
    """对一个库应用全部待应用迁移；返回本库应用的迁移数。"""
    conn = await _connect(dsn)
    try:
        await conn.execute(_CREATE_VERSION_TABLE)
        applied = await applied_versions(conn)
        pending = [
            (version, name, path)
            for version, name, path in discover_migrations()
            if version not in applied
        ]
        if not pending:
            LOGGER.info("数据库已是最新版本")
            return 0
        for version, name, path in pending:
            LOGGER.info("应用迁移 %s %s", version, name)
            sql_text = _expand_includes(path.read_text(encoding="utf-8"), path)
            statements = split_statements(sql_text)
            async with conn.transaction():
                for stmt in statements:
                    await conn.execute(stmt)
                await conn.execute(
                    "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)",
                    version,
                    name,
                )
            LOGGER.info("迁移 %s 完成", version)
        LOGGER.info("全部迁移已应用（共 %d 个）", len(pending))
        return len(pending)
    finally:
        await conn.close()


async def cmd_upgrade(dsn: str) -> int:
    await _upgrade_single(dsn)
    return 0


async def cmd_upgrade_all_tenants(control_dsn: str, template: str) -> int:
    """逐租户库 upgrade：控制库自身 + 注册表登记的每个租户库。

    单库兼容(模板为空)时只升级控制库,行为等同 cmd_upgrade。
    """
    from agentos.infrastructure.postgres.tenant_directory import (
        TenantDirectoryError,
        sanitize_tenant_id,
    )

    await _upgrade_single(control_dsn)
    if not template:
        LOGGER.info("未配置租户分库模板，仅升级控制库")
        return 0

    control_conn = await _connect(control_dsn)
    try:
        rows = await control_conn.fetch("SELECT slug, dsn FROM tenants ORDER BY slug")
    finally:
        await control_conn.close()

    failures = 0
    for row in rows:
        tenant_id = str(row["slug"])
        tenant_dsn = row["dsn"] and str(row["dsn"])
        if not tenant_dsn:
            try:
                tenant_dsn = template.format(tenant_id=sanitize_tenant_id(tenant_id))
            except TenantDirectoryError:
                LOGGER.warning("租户标识符非法，跳过：%s", tenant_id)
                continue
        LOGGER.info("升级租户库：%s", tenant_id)
        try:
            await _upgrade_single(tenant_dsn)
        except asyncpg.PostgresError as exc:
            failures += 1
            LOGGER.error("租户库 %s 升级失败：%s", tenant_id, exc)
    if failures:
        LOGGER.error("有 %d 个租户库升级失败", failures)
        return 1
    return 0


async def cmd_baseline(dsn: str, *, version: str) -> int:
    conn = await _connect(dsn)
    try:
        migrations = discover_migrations()
        known = {v for v, _, _ in migrations}
        if version == "latest":
            # schema.sql 建的库已经是全部 DDL 的合并结果，基线就是最新版本。
            version = max(known)
        if version not in known:
            raise MigrationError(f"未知版本：{version}（versions/ 目录中不存在）")
        await conn.execute(_CREATE_VERSION_TABLE)
        # 标记目标版本及之前的全部历史迁移：baseline 语义是「存量库已手工
        # 应用到该版本」，不是只记一行。
        to_mark = [(v, n) for v, n, _ in migrations if v <= version]
        async with conn.transaction():
            for v, n in to_mark:
                exists = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)", v
                )
                if exists:
                    continue
                await conn.execute(
                    "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", v, n
                )
        LOGGER.info("已标记基线至 %s（%d 个版本，不执行任何 DDL）", version, len(to_mark))
        return 0
    finally:
        await conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="AgentOS Schema 版本化迁移工具")
    parser.add_argument("command", choices=["status", "upgrade", "baseline"])
    parser.add_argument("--dsn", default="", help="PostgreSQL DSN；缺省读 AGENTOS_DATABASE_URL")
    parser.add_argument(
        "--version",
        default="latest",
        help="baseline 的目标版本（默认 latest = 全部已知版本，适用于刚跑完 schema.sql 的新库）",
    )
    parser.add_argument(
        "--all-tenants",
        action="store_true",
        help="upgrade 时逐租户库升级（读 AGENTOS_TENANT_DATABASE_URL_TEMPLATE）",
    )
    args = parser.parse_args(argv)

    _load_dotenv()
    dsn = args.dsn or os.environ.get("AGENTOS_DATABASE_URL", "")
    if not dsn:
        LOGGER.error("缺少 DSN：请传 --dsn 或设置 AGENTOS_DATABASE_URL")
        return 2

    try:
        if args.command == "status":
            return asyncio.run(cmd_status(dsn))
        if args.command == "upgrade":
            if args.all_tenants:
                template = os.environ.get("AGENTOS_TENANT_DATABASE_URL_TEMPLATE", "")
                return asyncio.run(cmd_upgrade_all_tenants(dsn, template))
            return asyncio.run(cmd_upgrade(dsn))
        return asyncio.run(cmd_baseline(dsn, version=args.version))
    except MigrationError as exc:
        LOGGER.error("迁移失败：%s", exc)
        return 1
    except asyncpg.PostgresError as exc:
        LOGGER.error("数据库错误：%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
