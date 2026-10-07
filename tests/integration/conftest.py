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
