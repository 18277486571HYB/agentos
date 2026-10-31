from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import pytest
import pytest_asyncio

_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "scripts" / "schema.sql"
_REPO_ROOT = Path(__file__).resolve().parents[2]
"""schema.sql 是给 psql 用的，含 ``\i <path>`` 元命令；asyncpg 不认识它。
在测试侧把 include 展开成真实内容，既保持 schema.sql 对 psql 可直接执行，
又让集成测试能真正建表——否则这里会静默失败成「语法错误」而 CI 又跳过。"""


def _expand_psql_includes(sql: str, *, base: Path) -> str:
    lines: list[str] = []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("\\i "):
            target = base / stripped[3:].strip()
            if not target.is_file():
                raise FileNotFoundError(f"schema.sql 引用的文件不存在：{target}")
            lines.append(target.read_text(encoding="utf-8"))
        else:
            lines.append(line)
    return "\n".join(lines)


@pytest_asyncio.fixture
async def postgres_pool() -> AsyncIterator[asyncpg.Pool]:
    """为每个测试创建隔离 Schema；未显式配置时不接触本地或生产数据库。"""
    dsn = os.environ.get("AGENTOS_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("未设置 AGENTOS_TEST_POSTGRES_DSN")

    schema = f"agentos_test_{uuid.uuid4().hex}"
    admin = await asyncpg.connect(dsn)
    try:
        # 标识符只由本测试生成的十六进制 UUID 组成，不接受用户输入。
        await admin.execute(f"CREATE SCHEMA {schema}")
    finally:
        await admin.close()

    async def set_search_path(connection: asyncpg.Connection) -> None:
        await connection.execute("SELECT set_config('search_path', $1, false)", schema)

    pool = await asyncpg.create_pool(
        dsn,
        min_size=1,
        max_size=4,
        init=set_search_path,
        setup=set_search_path,
    )
    try:
        schema_sql = await asyncio.to_thread(_SCHEMA_PATH.read_text, encoding="utf-8")
        schema_sql = _expand_psql_includes(schema_sql, base=_REPO_ROOT)
        async with pool.acquire() as connection:
            await connection.execute(schema_sql)
        yield pool
    finally:
        await pool.close()
        admin = await asyncpg.connect(dsn)
        try:
            await admin.execute(f"DROP SCHEMA {schema} CASCADE")
        finally:
            await admin.close()


@pytest_asyncio.fixture
async def rabbit_connection() -> AsyncIterator[tuple[Any, Any]]:
    """连接显式指定的 RabbitMQ，测试只使用 UUID 命名的临时资源。"""
    url = os.environ.get("AGENTOS_TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("未设置 AGENTOS_TEST_RABBITMQ_URL")

    aio_pika = pytest.importorskip("aio_pika")
    connection = await aio_pika.connect_robust(url)
    try:
        yield connection, aio_pika
    finally:
        await connection.close()
