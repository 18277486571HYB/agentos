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
                                                        # （默认 0006，--version 指定）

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
    """展开 psql 风格的 \\i 引用（相对仓库根），不依赖 psql 安装。

    只允许引用 src/agentos/infrastructure/postgres/sql/ 下的文件，防止迁移
    文件越权读取任意路径。
    """
    lines: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("\\i "):
            rel = stripped[len("\\i ") :].strip()
            target = (_REPO_ROOT / rel).resolve()
            if _SQL_DIR.resolve() not in target.parents:
                raise MigrationError(f"迁移 {origin.name} 引用了 SQL 目录之外的文件：{rel}")
            if not target.exists():
                raise MigrationError(f"迁移 {origin.name} 引用的文件不存在：{rel}")
            lines.append(target.read_text(encoding="utf-8"))
        else:
            lines.append(line)
    return "\n".join(lines)


_DOLLAR_TAG_RE = re.compile(r"\$[A-Za-z_]*\$")

_COMMENT_LINE_RE = re.compile(r"^\s*--")


def _is_effective_statement(stmt: str) -> bool:
    """剔除纯注释/空白「语句」：asyncpg 对无 SQL 的文本 execute 会因
    服务端返回 NULL 命令标签而抛 AttributeError。"""
    return any(not _COMMENT_LINE_RE.match(line) and line.strip() for line in stmt.splitlines())


def _split_statements(sql_text: str) -> list[str]:
    """按分号拆分 SQL 文本；正确跳过 $tag$ ... $tag$（DO 块/函数体）内部。

    扫描逻辑：在 dollar-quote 外遇到「;」即切分；进入 $...$ 后，
    只有出现完全相同的闭合标签才恢复切分（嵌套同标签在 PG 中非法，可不虑）。
    注释行（-- 开头）中的分号不切分。
    """
    statements: list[str] = []
    buffer_start = 0
    pos = 0
    n = len(sql_text)
    open_tag: str | None = None
    while pos < n:
        ch = sql_text[pos]
        if open_tag is None:
            if ch == "-" and sql_text.startswith("--", pos):
                newline = sql_text.find("\n", pos)
                pos = n if newline == -1 else newline + 1
                continue
            match = _DOLLAR_TAG_RE.match(sql_text, pos)
            if match:
                open_tag = match.group(0)
                pos = match.end()
                continue
            if ch == ";":
                stmt = sql_text[buffer_start : pos + 1].strip()
                if stmt and stmt != ";" and _is_effective_statement(stmt):
                    statements.append(stmt)
                buffer_start = pos + 1
        else:
            close_at = sql_text.find(open_tag, pos)
            if close_at == -1:
                break  # 未闭合：剩余文本全部属于该块
            pos = close_at + len(open_tag)
            open_tag = None
            continue
        pos += 1
    tail = sql_text[buffer_start:].strip()
    if tail and _is_effective_statement(tail):
        statements.append(tail)
    return statements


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


async def cmd_upgrade(dsn: str) -> int:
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
            statements = _split_statements(sql_text)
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
        return 0
    finally:
        await conn.close()


async def cmd_baseline(dsn: str, *, version: str) -> int:
    conn = await _connect(dsn)
    try:
        migrations = discover_migrations()
        known = {v for v, _, _ in migrations}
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
    parser.add_argument("--version", default="0006", help="baseline 的目标版本（默认 0006）")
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
