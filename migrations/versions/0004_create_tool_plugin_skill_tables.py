"""创建 plugins、skills、tool_registry 表

迁移编号: 0004
依赖: 0003（task_leases 已存在）
回滚说明: downgrade() 删除所有本次新建表，数据不可恢复，生产环境回滚前须备份。
兼容性: 全为新表，不影响现有 API 行为。
"""

from __future__ import annotations

from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """创建 tool_registry / plugins / skills 表。"""

    # ── tool_registry ─────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS tool_registry (
            id               UUID         PRIMARY KEY,
            tenant_id        VARCHAR(128) NOT NULL,
            name             VARCHAR(256) NOT NULL,
            display_name     VARCHAR(256) NOT NULL,
            description      TEXT         NOT NULL DEFAULT '',
            version          VARCHAR(64)  NOT NULL,
            status           VARCHAR(32)  NOT NULL DEFAULT 'draft',
            risk_level       VARCHAR(32)  NOT NULL DEFAULT 'low',
            input_schema     JSONB        NOT NULL DEFAULT '{}',
            output_schema    JSONB        NOT NULL DEFAULT '{}',
            schema_version   VARCHAR(64)  NOT NULL DEFAULT '1.0.0',
            runtime_endpoint TEXT         NOT NULL DEFAULT '',
            metadata         JSONB        NOT NULL DEFAULT '{}',
            created_at       TIMESTAMPTZ  NOT NULL,
            updated_at       TIMESTAMPTZ  NOT NULL,
            UNIQUE (tenant_id, name, version)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_tool_registry_tenant_status
            ON tool_registry (tenant_id, status)
    """)

    # ── plugins ───────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS plugins (
            id             UUID         PRIMARY KEY,
            tenant_id      VARCHAR(128) NOT NULL,
            manifest_name  VARCHAR(256) NOT NULL,
            display_name   VARCHAR(256) NOT NULL,
            version        VARCHAR(64)  NOT NULL,
            description    TEXT         NOT NULL DEFAULT '',
            tools          TEXT[]       NOT NULL DEFAULT '{}',
            required_scopes TEXT[]      NOT NULL DEFAULT '{}',
            entry_endpoint TEXT         NOT NULL DEFAULT '',
            manifest_hash  VARCHAR(128) NOT NULL,
            status         VARCHAR(32)  NOT NULL DEFAULT 'pending_review',
            signed_by      VARCHAR(256) NULL,
            metadata       JSONB        NOT NULL DEFAULT '{}',
            created_at     TIMESTAMPTZ  NOT NULL,
            updated_at     TIMESTAMPTZ  NOT NULL,
            UNIQUE (tenant_id, manifest_name, version)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_plugins_tenant_status
            ON plugins (tenant_id, status)
    """)

    # ── skills ────────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS skills (
            id           UUID         PRIMARY KEY,
            tenant_id    VARCHAR(128) NOT NULL,
            name         VARCHAR(256) NOT NULL,
            display_name VARCHAR(256) NOT NULL,
            description  TEXT         NOT NULL DEFAULT '',
            instructions TEXT         NOT NULL DEFAULT '',
            tool_names   TEXT[]       NOT NULL DEFAULT '{}',
            version      VARCHAR(64)  NOT NULL DEFAULT '1.0.0',
            status       VARCHAR(32)  NOT NULL DEFAULT 'draft',
            metadata     JSONB        NOT NULL DEFAULT '{}',
            created_at   TIMESTAMPTZ  NOT NULL,
            updated_at   TIMESTAMPTZ  NOT NULL,
            UNIQUE (tenant_id, name, version)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_skills_tenant_status
            ON skills (tenant_id, status)
    """)


def downgrade() -> None:
    """删除本次所有新表。"""
    op.execute("DROP TABLE IF EXISTS skills")
    op.execute("DROP TABLE IF EXISTS plugins")
    op.execute("DROP TABLE IF EXISTS tool_registry")
