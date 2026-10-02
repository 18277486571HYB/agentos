"""Alembic 迁移环境：连接 PostgreSQL 并执行版本迁移。"""

from __future__ import annotations

import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

# Alembic Config 对象，提供访问 .ini 文件值的接口
config = context.config

# 从 alembic.ini 配置文件设置日志
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# 从环境变量读取数据库 URL，不硬编码任何连接信息
_database_url = os.environ.get("AGENTOS_DATABASE_URL")
if _database_url:
    config.set_main_option("sqlalchemy.url", _database_url)

target_metadata = None  # AgentOS 使用原始 SQL 迁移，不依赖 ORM metadata


def run_migrations_offline() -> None:
    """在离线模式下运行迁移，仅生成 SQL 脚本，不连接数据库。"""
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """在在线模式下运行迁移，连接数据库并执行迁移操作。"""
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
