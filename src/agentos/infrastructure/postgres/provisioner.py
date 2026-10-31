"""租户库供给:建库 → 建 schema → 记录迁移基线 → 写注册表。

为什么不复用 migrate.py:CREATE DATABASE 不能在事务/多语句中执行,
而迁移 runner 全程单连接逐句执行;建库需要独立的 autocommit 连接,
随后所有步骤再回落到新库连接。

安全:
- 库名从租户标识符派生(消毒),DSN 由模板格式化,绝不拼接调用方原文
  (sanitize_tenant_id 白名单)。
- 已存在的库不重建;schema.sql 全 IF NOT EXISTS,重复执行幂等。
- 注册表写入在各租户自己的控制库;dsn 与库名一一对应。
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

import asyncpg  # type: ignore[import-untyped]

from agentos.infrastructure.postgres.schema_loader import load_schema_statements
from agentos.infrastructure.postgres.tenant_directory import sanitize_tenant_id

LOGGER = logging.getLogger(__name__)

# 初始建库即视为已应用全部历史版本(与 schema.sql 内容一致);基线取最高版本。
_VERSIONS_DIR = Path(__file__).resolve().parents[4] / "migrations" / "versions"
_VERSION_FILE_RE = re.compile(r"^(\d{4})_(.+)\.sql$")


class ProvisionError(RuntimeError):
    """建库或初始化失败。"""


def _discover_versions() -> list[tuple[str, str]]:
    """扫描迁移目录,返回 (version, name) 升序列表。"""
    if not _VERSIONS_DIR.exists():
        raise ProvisionError(f"迁移目录不存在:{_VERSIONS_DIR}")
    found: list[tuple[str, str]] = []
    for entry in sorted(_VERSIONS_DIR.iterdir()):
        match = _VERSION_FILE_RE.match(entry.name)
        if match is not None:
            found.append((match.group(1), match.group(2)))
    if not found:
        raise ProvisionError("migrations/versions/ 中没有任何 .sql 迁移文件")
    return found


class TenantProvisioner:
    """按模板 DSN 创建并初始化租户库。"""

    def __init__(self, *, template: str, admin_dsn: str) -> None:
        if "{tenant_id}" not in template:
            raise ProvisionError("模板必须包含 {tenant_id} 占位符")
        self._template = template
        self._admin_dsn = admin_dsn

    def dsn_for(self, tenant_id: str) -> str:
        return self._template.format(tenant_id=sanitize_tenant_id(tenant_id))

    def database_name(self, tenant_id: str) -> str:
        """从格式化后的 DSN 解析库名,保证与模板渲染结果严格一致。"""
        from urllib.parse import urlsplit

        path = urlsplit(self.dsn_for(tenant_id)).path.lstrip("/")
        if not path:
            raise ProvisionError("DSN 中缺少数据库名")
        return path

    async def provision(self, tenant_id: str) -> str:
        """创建并初始化租户库;返回其 DSN。已存在则仅确保 schema。"""
        dsn = self.dsn_for(tenant_id)
        db_name = self.database_name(tenant_id)
        await self._create_database_if_absent(db_name)
        conn = await asyncpg.connect(dsn)
        try:
            await self._apply_schema(conn)
            await self._record_baseline(conn)
        except Exception as exc:
            await conn.close()
            raise ProvisionError(f"初始化租户库 {db_name} 失败:{exc}") from exc
        else:
            await conn.close()
        LOGGER.info("租户库已就绪:%s", db_name)
        return dsn

    async def _create_database_if_absent(self, db_name: str) -> None:
        # CREATE DATABASE 不能参数化(标识符),库名已由白名单消毒,无注入面。
        admin = await asyncpg.connect(self._admin_dsn)
        try:
            exists = await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", db_name)
            if exists:
                LOGGER.info("租户库已存在,跳过创建:%s", db_name)
                return
            await admin.execute(f'CREATE DATABASE "{db_name}"')
            LOGGER.info("已创建租户库:%s", db_name)
        finally:
            await admin.close()

    async def drop_database(self, tenant_id: str) -> bool:
        """删除租户库（不可恢复）；返回是否真的删除了。

        仅由租户永久删除流程调用，且调用方必须已确认租户处于 deleted 状态。
        先强制断开该库上的残留连接，否则 DROP DATABASE 会因为「有其他会话」失败。
        库名来自白名单消毒后的模板渲染结果，不接受调用方原文。
        """
        db_name = self.database_name(tenant_id)
        admin = await asyncpg.connect(self._admin_dsn)
        try:
            exists = await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", db_name)
            if not exists:
                LOGGER.info("租户库不存在,无需删除:%s", db_name)
                return False
            await admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await admin.execute(f'DROP DATABASE "{db_name}"')
            LOGGER.warning("已删除租户库:%s", db_name)
            return True
        finally:
            await admin.close()

    async def _apply_schema(self, conn: asyncpg.Connection) -> None:
        for stmt in load_schema_statements():
            await conn.execute(stmt)

    async def _record_baseline(self, conn: asyncpg.Connection) -> None:
        """建库即基线:记录全部历史版本,避免 upgrade 重跑 0001-0009 的 DDL。"""
        versions = _discover_versions()
        for version, name in versions:
            await conn.execute(
                "INSERT INTO schema_migrations (version, name) VALUES ($1, $2) "
                "ON CONFLICT (version) DO NOTHING",
                version,
                name,
            )
        LOGGER.info("租户库迁移基线已记录(共 %d 个版本)", len(versions))
