"""RLS（行级安全）集成测试：验证多租户隔离在数据库层真实生效。

前置：AGENTOS_TEST_POSTGRES_DSN 指向真实 PostgreSQL；conftest 会为每个
测试创建隔离 schema 并执行 scripts/schema.sql（含 RLS 策略）。

关键断言（全部针对非超级用户视角——测试用 SET ROLE agentos_app 模拟
受 RLS 约束的应用角色；若服务器没有该角色则跳过，保持 CI 可跑）。
"""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest
import pytest_asyncio
from tests.integration.conftest import _REPO_ROOT, _expand_psql_includes

_RLS_ROLE = "agentos_app"

_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "scripts" / "schema.sql"

_APP_ROLE_SETUP = """
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentos_app') THEN
        CREATE ROLE agentos_app NOLOGIN;
    END IF;
END
$$;
GRANT USAGE ON SCHEMA {schema} TO agentos_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO agentos_app;
"""


@pytest_asyncio.fixture
async def rls_pool() -> Any:
    """创建独立 schema + RLS 策略 + 受约束测试角色的连接池。"""
    import os

    dsn = os.environ.get("AGENTOS_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("未设置 AGENTOS_TEST_POSTGRES_DSN")

    schema = f"agentos_rls_test_{uuid.uuid4().hex}"
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f"CREATE SCHEMA {schema}")

        async def set_search_path(connection: asyncpg.Connection) -> None:
            await connection.execute("SELECT set_config('search_path', $1, false)", schema)

        pool = await asyncpg.create_pool(
            dsn, min_size=1, max_size=2, init=set_search_path, setup=set_search_path
        )
        schema_sql = await asyncio.to_thread(_SCHEMA_PATH.read_text, encoding="utf-8")
        schema_sql = _expand_psql_includes(schema_sql, base=_REPO_ROOT)
        async with pool.acquire() as connection:
            await connection.execute(schema_sql)
        # 无超级用户权限（如托管 PG 的普通用户）时跳过：无法创建角色。
        try:
            await admin.execute(_APP_ROLE_SETUP.format(schema=schema))
        except asyncpg.InsufficientPrivilegeError:
            await pool.close()
            await admin.execute(f"DROP SCHEMA {schema} CASCADE")
            pytest.skip("当前数据库用户无权创建测试角色，跳过 RLS 验证")
        yield pool
        await pool.close()
        await admin.execute(f"DROP SCHEMA {schema} CASCADE")
    finally:
        await admin.close()


async def _insert_session(conn: asyncpg.Connection, tenant: str) -> str:  # type: ignore[type-arg]
    sid = str(uuid.uuid4())
    # 超级用户（fixture 建数据）不受 RLS 约束，直接插。
    await conn.execute(
        "INSERT INTO sessions (id, tenant_id, user_id, status, created_at, updated_at) "
        "VALUES ($1::uuid, $2, 'rls-test', 'idle', now(), now())",
        sid,
        tenant,
    )
    return sid


@pytest.mark.asyncio
async def test_rls_same_tenant_visible(rls_pool: Any) -> None:
    """绑定本租户后可见自己的行。"""
    async with rls_pool.acquire() as conn:
        sid = await _insert_session(conn, "tenant-a")
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-a', true)")
                rows = await conn.fetch("SELECT id FROM sessions WHERE id = $1::uuid", sid)
                assert len(rows) == 1
        finally:
            await conn.execute("RESET ROLE")


@pytest.mark.asyncio
async def test_rls_cross_tenant_invisible(rls_pool: Any) -> None:
    """绑定 tenant-a 后查不到 tenant-b 的行，即便 SQL 显式要求。"""
    async with rls_pool.acquire() as conn:
        _insert_session(conn, "tenant-b")
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-a', true)")
                rows = await conn.fetch("SELECT id FROM sessions")
                assert rows == []
                # 显式按别的租户查询也被 RLS 拦截（应用层漏写条件的兜底）。
                sneaky = await conn.fetch("SELECT id FROM sessions WHERE tenant_id = 'tenant-b'")
                assert sneaky == []
        finally:
            await conn.execute("RESET ROLE")


@pytest.mark.asyncio
async def test_rls_unset_tenant_sees_nothing(rls_pool: Any) -> None:
    """未设置 app.tenant_id（RLS fail-closed）：查询为空。"""
    async with rls_pool.acquire() as conn:
        _insert_session(conn, "tenant-a")
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            rows = await conn.fetch("SELECT id FROM sessions")
            assert rows == []
        finally:
            await conn.execute("RESET ROLE")


@pytest.mark.asyncio
async def test_rls_platform_rows_readable_by_all(rls_pool: Any) -> None:
    """tool_registry 的 __platform__ 行对所有租户可读。"""
    async with rls_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO tool_registry (id, tenant_id, name, display_name, description, "
            "version, status, risk_level, input_schema, output_schema, runtime_endpoint, "
            "created_at, updated_at) "
            "VALUES ($1::uuid, '__platform__', 'demo.tool', 'demo', 'd', '1', 'active', "
            "'low', '{}'::jsonb, '{}'::jsonb, 'inprocess://x', now(), now())",
            str(uuid.uuid4()),
        )
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-a', true)")
                rows = await conn.fetch("SELECT name FROM tool_registry")
                assert [r["name"] for r in rows] == ["demo.tool"]
                # 但写入只允许本租户：试图写 __platform__ 行被 WITH CHECK 拒绝。
                with pytest.raises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(
                        "INSERT INTO tool_registry (id, tenant_id, name, display_name, "
                        "description, version, status, risk_level, input_schema, "
                        "output_schema, runtime_endpoint, created_at, updated_at) "
                        "VALUES ($1::uuid, '__platform__', 'x', 'x', 'x', '1', 'active', "
                        "'low', '{}'::jsonb, '{}'::jsonb, 'inprocess://x', now(), now())",
                        str(uuid.uuid4()),
                    )
        finally:
            await conn.execute("RESET ROLE")


@pytest.mark.asyncio
async def test_rls_settings_global_default_visible(rls_pool: Any) -> None:
    """agent_settings 的全局默认行（'*'）对本租户可读；写仅限本租户。"""
    async with rls_pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO agent_settings (tenant_id, key, value, version) "
            "VALUES ('*', 'attachment.max_bytes', '20971520'::jsonb, 1)"
        )
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-a', true)")
                rows = await conn.fetch(
                    "SELECT tenant_id FROM agent_settings WHERE key = 'attachment.max_bytes'"
                )
                assert [r["tenant_id"] for r in rows] == ["*"]
        finally:
            await conn.execute("RESET ROLE")


@pytest.mark.asyncio
async def test_rls_cross_tenant_write_blocked(rls_pool: Any) -> None:
    """绑定 tenant-a 时写入 tenant-b 的行被 WITH CHECK 拒绝。"""
    async with rls_pool.acquire() as conn:
        await conn.execute(f"SET ROLE {_RLS_ROLE}")
        try:
            async with conn.transaction():
                await conn.execute("SELECT set_config('app.tenant_id', 'tenant-a', true)")
                with pytest.raises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(
                        "INSERT INTO sessions "
                        "(id, tenant_id, user_id, status, created_at, updated_at) "
                        "VALUES ($1::uuid, 'tenant-b', 'rls-test', 'idle', now(), now())",
                        str(uuid.uuid4()),
                    )
        finally:
            await conn.execute("RESET ROLE")
