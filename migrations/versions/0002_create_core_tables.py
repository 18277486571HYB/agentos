"""创建核心业务表

迁移编号: 0002
依赖: 0001（agent_runs / agent_steps 已存在）
回滚说明: downgrade() 删除本次所有新表，数据不可恢复，生产环境回滚前须备份。
兼容性: 全为新表，不影响 0001 已有表结构和已有 API。
"""

from __future__ import annotations

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """创建 tenants / agents / agent_versions / sessions / tasks /
    agent_events / approvals / artifacts / usage_records / operations / outbox 表。
    """

    # ── tenants ──────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS tenants (
            id          UUID         PRIMARY KEY,
            slug        VARCHAR(128) NOT NULL,
            name        VARCHAR(256) NOT NULL,
            status      VARCHAR(32)  NOT NULL DEFAULT 'active',
            created_at  TIMESTAMPTZ  NOT NULL,
            updated_at  TIMESTAMPTZ  NOT NULL,
            UNIQUE (slug)
        )
    """)

    # ── agents ───────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS agents (
            id          UUID         PRIMARY KEY,
            tenant_id   VARCHAR(128) NOT NULL,
            name        VARCHAR(256) NOT NULL,
            slug        VARCHAR(128) NOT NULL,
            description TEXT         NOT NULL DEFAULT '',
            status      VARCHAR(32)  NOT NULL DEFAULT 'draft',
            created_at  TIMESTAMPTZ  NOT NULL,
            updated_at  TIMESTAMPTZ  NOT NULL,
            UNIQUE (tenant_id, slug)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_agents_tenant_status
            ON agents (tenant_id, status)
    """)

    # ── agent_versions ────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS agent_versions (
            id             UUID         PRIMARY KEY,
            agent_id       UUID         NOT NULL REFERENCES agents (id) ON DELETE CASCADE,
            tenant_id      VARCHAR(128) NOT NULL,
            version_number INTEGER      NOT NULL,
            instructions   TEXT         NOT NULL DEFAULT '',
            model_config   JSONB        NOT NULL DEFAULT '{}',
            tool_names     TEXT[]       NOT NULL DEFAULT '{}',
            skill_names    TEXT[]       NOT NULL DEFAULT '{}',
            published      BOOLEAN      NOT NULL DEFAULT FALSE,
            created_at     TIMESTAMPTZ  NOT NULL,
            UNIQUE (agent_id, version_number)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_agent_versions_tenant_agent
            ON agent_versions (tenant_id, agent_id)
    """)

    # ── sessions ─────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS sessions (
            id               UUID         PRIMARY KEY,
            tenant_id        VARCHAR(128) NOT NULL,
            agent_id         UUID         NOT NULL,
            agent_version_id UUID         NOT NULL,
            user_id          VARCHAR(256) NOT NULL,
            title            TEXT         NOT NULL DEFAULT '',
            status           VARCHAR(32)  NOT NULL DEFAULT 'idle',
            metadata         JSONB        NOT NULL DEFAULT '{}',
            created_at       TIMESTAMPTZ  NOT NULL,
            updated_at       TIMESTAMPTZ  NOT NULL
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_sessions_tenant_agent
            ON sessions (tenant_id, agent_id, created_at DESC)
    """)

    # ── tasks ────────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS tasks (
            id             UUID         PRIMARY KEY,
            tenant_id      VARCHAR(128) NOT NULL,
            session_id     UUID         NOT NULL,
            agent_run_id   UUID         NULL,
            status         VARCHAR(32)  NOT NULL DEFAULT 'pending',
            input_message  TEXT         NOT NULL,
            output_message TEXT         NULL,
            error_message  TEXT         NULL,
            lease_id       TEXT         NULL,
            metadata       JSONB        NOT NULL DEFAULT '{}',
            created_at     TIMESTAMPTZ  NOT NULL,
            updated_at     TIMESTAMPTZ  NOT NULL,
            finished_at    TIMESTAMPTZ  NULL
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_tasks_tenant_session
            ON tasks (tenant_id, session_id, created_at DESC)
    """)

    # PENDING Task 列表由 Worker 轮询，全局扫描故不加 tenant 前缀
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_tasks_status_pending
            ON tasks (status, created_at)
            WHERE status = 'pending'
    """)

    # ── agent_events ──────────────────────────────────────────────────────────
    # sequence 由应用层 EventStore 在同一事务内计算后写入，非 DB serial。
    # UNIQUE(session_id, sequence) 防止并发乱序写入。
    op.execute("""
        CREATE TABLE IF NOT EXISTS agent_events (
            id              UUID         PRIMARY KEY,
            tenant_id       VARCHAR(128) NOT NULL,
            session_id      UUID         NOT NULL,
            task_id         UUID         NULL,
            event_type      VARCHAR(64)  NOT NULL,
            payload         JSONB        NOT NULL DEFAULT '{}',
            schema_version  INTEGER      NOT NULL DEFAULT 1,
            sequence        BIGINT       NOT NULL,
            step_index      INTEGER      NULL,
            correlation_id  TEXT         NULL,
            occurred_at     TIMESTAMPTZ  NOT NULL,
            UNIQUE (session_id, sequence)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_agent_events_tenant_session
            ON agent_events (tenant_id, session_id, sequence)
    """)

    # ── approvals ────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS approvals (
            id              UUID         PRIMARY KEY,
            tenant_id       VARCHAR(128) NOT NULL,
            task_id         UUID         NOT NULL,
            run_id          UUID         NOT NULL,
            step_id         UUID         NULL,
            prompt          TEXT         NOT NULL,
            status          VARCHAR(32)  NOT NULL DEFAULT 'pending',
            expires_at      TIMESTAMPTZ  NOT NULL,
            decided_by      VARCHAR(256) NULL,
            decision_reason TEXT         NULL,
            metadata        JSONB        NOT NULL DEFAULT '{}',
            created_at      TIMESTAMPTZ  NOT NULL,
            updated_at      TIMESTAMPTZ  NOT NULL
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_approvals_tenant_task_status
            ON approvals (tenant_id, task_id, status)
    """)

    # ── artifacts ────────────────────────────────────────────────────────────
    op.execute("""
        CREATE TABLE IF NOT EXISTS artifacts (
            id            UUID         PRIMARY KEY,
            tenant_id     VARCHAR(128) NOT NULL,
            task_id       UUID         NOT NULL,
            run_id        UUID         NOT NULL,
            step_id       UUID         NULL,
            artifact_type VARCHAR(32)  NOT NULL,
            display_name  TEXT         NOT NULL,
            storage_uri   TEXT         NOT NULL,
            mime_type     VARCHAR(128) NOT NULL,
            size_bytes    BIGINT       NOT NULL DEFAULT 0,
            status        VARCHAR(32)  NOT NULL DEFAULT 'pending',
            metadata      JSONB        NOT NULL DEFAULT '{}',
            created_at    TIMESTAMPTZ  NOT NULL,
            updated_at    TIMESTAMPTZ  NOT NULL
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_artifacts_tenant_task
            ON artifacts (tenant_id, task_id)
    """)

    # ── usage_records ────────────────────────────────────────────────────────
    # append-only，不支持 UPDATE
    op.execute("""
        CREATE TABLE IF NOT EXISTS usage_records (
            id                   UUID         PRIMARY KEY,
            tenant_id            VARCHAR(128) NOT NULL,
            agent_id             VARCHAR(256) NOT NULL,
            session_id           UUID         NULL,
            task_id              UUID         NULL,
            run_id               UUID         NULL,
            category             VARCHAR(64)  NOT NULL,
            quantity             BIGINT       NOT NULL,
            model_id             VARCHAR(128) NULL,
            unit_cost_micro_usd  BIGINT       NOT NULL DEFAULT 0,
            correlation_id       TEXT         NULL,
            metadata             JSONB        NOT NULL DEFAULT '{}',
            occurred_at          TIMESTAMPTZ  NOT NULL
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_usage_records_tenant_occurred
            ON usage_records (tenant_id, occurred_at)
    """)

    # ── operations ───────────────────────────────────────────────────────────
    # operation_id 是调用方提供的幂等键；UNIQUE(operation_id, tenant_id) 保证同租户下幂等。
    op.execute("""
        CREATE TABLE IF NOT EXISTS operations (
            operation_id    TEXT         NOT NULL,
            tenant_id       VARCHAR(128) NOT NULL,
            category        VARCHAR(128) NOT NULL,
            intent          TEXT         NOT NULL,
            status          VARCHAR(32)  NOT NULL DEFAULT 'pending',
            result_summary  TEXT         NULL,
            metadata        JSONB        NOT NULL DEFAULT '{}',
            created_at      TIMESTAMPTZ  NOT NULL,
            resolved_at     TIMESTAMPTZ  NULL,
            PRIMARY KEY (operation_id, tenant_id)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_operations_tenant_status
            ON operations (tenant_id, status)
            WHERE status = 'unknown'
    """)

    # ── outbox ───────────────────────────────────────────────────────────────
    # 业务写入与 Outbox 消息在同一事务提交；投递 Worker（步骤 6）负责读取和发送。
    op.execute("""
        CREATE TABLE IF NOT EXISTS outbox (
            id               UUID         PRIMARY KEY,
            topic            VARCHAR(256) NOT NULL,
            payload          BYTEA        NOT NULL,
            idempotency_key  TEXT         NOT NULL,
            tenant_id        VARCHAR(128) NOT NULL,
            created_at       TIMESTAMPTZ  NOT NULL,
            delivered_at     TIMESTAMPTZ  NULL,
            UNIQUE (idempotency_key)
        )
    """)

    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_outbox_undelivered
            ON outbox (created_at)
            WHERE delivered_at IS NULL
    """)


def downgrade() -> None:
    """删除本次所有新表（顺序须与外键方向相反）。"""
    op.execute("DROP TABLE IF EXISTS outbox")
    op.execute("DROP TABLE IF EXISTS operations")
    op.execute("DROP TABLE IF EXISTS usage_records")
    op.execute("DROP TABLE IF EXISTS artifacts")
    op.execute("DROP TABLE IF EXISTS approvals")
    op.execute("DROP TABLE IF EXISTS agent_events")
    op.execute("DROP TABLE IF EXISTS tasks")
    op.execute("DROP TABLE IF EXISTS sessions")
    op.execute("DROP TABLE IF EXISTS agent_versions")
    op.execute("DROP TABLE IF EXISTS agents")
    op.execute("DROP TABLE IF EXISTS tenants")
