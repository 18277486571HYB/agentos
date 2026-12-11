-- AgentOS 数据库 Schema
-- 从原 Alembic 迁移文件提取，按依赖顺序排列
-- 首次部署：psql -U postgres -d agentos -f scripts/schema.sql
-- 已有库只需执行 CREATE TABLE IF NOT EXISTS，不会破坏现有数据

-- ── agent_runs ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS agent_runs (
    id          UUID         PRIMARY KEY,
    tenant_id   VARCHAR(128) NOT NULL,
    agent_id    VARCHAR(256) NOT NULL,
    status      VARCHAR(32)  NOT NULL DEFAULT 'pending',
    metadata    JSONB        NOT NULL DEFAULT '{}',
    created_at  TIMESTAMPTZ  NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL,
    finished_at TIMESTAMPTZ  NULL
);

CREATE INDEX IF NOT EXISTS idx_agent_runs_tenant_status
    ON agent_runs (tenant_id, status);

-- ── agent_steps ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS agent_steps (
    id            UUID         PRIMARY KEY,
    run_id        UUID         NOT NULL
        REFERENCES agent_runs (id) ON DELETE CASCADE,
    tenant_id     VARCHAR(128) NOT NULL,
    step_index    INTEGER      NOT NULL,
    status        VARCHAR(32)  NOT NULL DEFAULT 'pending',
    created_at    TIMESTAMPTZ  NOT NULL,
    finished_at   TIMESTAMPTZ  NULL,
    input_data    TEXT         NULL,
    output_data   TEXT         NULL,
    error_message TEXT         NULL,
    UNIQUE (run_id, step_index)
);

CREATE INDEX IF NOT EXISTS idx_agent_steps_tenant_run
    ON agent_steps (tenant_id, run_id, step_index);

-- ── tenants ──────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS tenants (
    id          UUID         PRIMARY KEY,
    slug        VARCHAR(128) NOT NULL,
    name        VARCHAR(256) NOT NULL,
    status      VARCHAR(32)  NOT NULL DEFAULT 'active',
    dsn         TEXT,
    created_at  TIMESTAMPTZ  NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL,
    UNIQUE (slug)
);

-- ── sessions ─────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS sessions (
    id               UUID         PRIMARY KEY,
    tenant_id        VARCHAR(128) NOT NULL,
    user_id          VARCHAR(256) NOT NULL,
    title            TEXT         NOT NULL DEFAULT '',
    status           VARCHAR(32)  NOT NULL DEFAULT 'idle',
    metadata         JSONB        NOT NULL DEFAULT '{}',
    config           JSONB        NOT NULL DEFAULT '{}',
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_tenant_created
    ON sessions (tenant_id, created_at DESC);


-- Existing installations may retain historical Agent columns/data; new runtime
-- sessions use only the immutable config JSON document.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS config JSONB NOT NULL DEFAULT '{}';

-- Historical 0002 installations made these retired columns mandatory.  The
-- current Session repository no longer supplies them, so make them nullable
-- without dropping their data or indexes.  The conditional block is safe for
-- fresh installations where the retired columns do not exist.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'sessions'
          AND column_name = 'agent_id'
    ) THEN
        EXECUTE format(
            'ALTER TABLE %I.sessions ALTER COLUMN agent_id DROP NOT NULL',
            current_schema()
        );
    END IF;
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'sessions'
          AND column_name = 'agent_version_id'
    ) THEN
        EXECUTE format(
            'ALTER TABLE %I.sessions ALTER COLUMN agent_version_id DROP NOT NULL',
            current_schema()
        );
    END IF;
END
$$;

-- ── tasks ────────────────────────────────────────────────────────────────────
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
);

ALTER TABLE tasks ADD COLUMN IF NOT EXISTS recovery_generation BIGINT NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS recovery_claimed_until TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS idx_tasks_recovery_claim
    ON tasks (recovery_claimed_until, updated_at)
    WHERE status IN ('running', 'paused');

CREATE INDEX IF NOT EXISTS idx_tasks_tenant_session
    ON tasks (tenant_id, session_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_tasks_status_pending
    ON tasks (status, created_at)
    WHERE status = 'pending';

-- ── agent_events（按月分区，事实源 append-only）────────────────────────────
CREATE TABLE IF NOT EXISTS agent_events (
    id              UUID         NOT NULL,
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
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_events_session_seq
    ON agent_events (session_id, sequence, occurred_at);
CREATE INDEX IF NOT EXISTS idx_agent_events_tenant_session
    ON agent_events (tenant_id, session_id, sequence);
CREATE INDEX IF NOT EXISTS idx_agent_events_tenant_occurred
    ON agent_events (tenant_id, occurred_at);

-- ── approvals ────────────────────────────────────────────────────────────────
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
    updated_at      TIMESTAMPTZ  NOT NULL,
    tool_call_id    TEXT         NULL
);

CREATE INDEX IF NOT EXISTS idx_approvals_tenant_task_status
    ON approvals (tenant_id, task_id, status);

CREATE INDEX IF NOT EXISTS idx_approvals_tenant_task_toolcall
    ON approvals (tenant_id, task_id, tool_call_id);

-- ── artifacts ────────────────────────────────────────────────────────────────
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
);

CREATE INDEX IF NOT EXISTS idx_artifacts_tenant_task
    ON artifacts (tenant_id, task_id);

-- ── usage_records（按月分区，计费事实 append-only）──────────────────────────
CREATE TABLE IF NOT EXISTS usage_records (
    id                   UUID          NOT NULL,
    tenant_id            VARCHAR(128)  NOT NULL,
    agent_id             VARCHAR(256)  NOT NULL,
    session_id           UUID          NULL,
    task_id              UUID          NULL,
    run_id               UUID          NULL,
    category             VARCHAR(64)   NOT NULL,
    quantity             BIGINT        NOT NULL,
    model_id             VARCHAR(128)  NULL,
    unit_cost_micro_usd  BIGINT        NOT NULL DEFAULT 0,
    correlation_id       TEXT          NULL,
    metadata             JSONB         NOT NULL DEFAULT '{}',
    occurred_at          TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE INDEX IF NOT EXISTS idx_usage_records_tenant_occurred
    ON usage_records (tenant_id, occurred_at);

-- 幂等由 usage_idempotency_keys 认领保证（见表尾）；对账查询仍需该列组合索引。
CREATE INDEX IF NOT EXISTS idx_usage_records_tenant_correlation_category
    ON usage_records (tenant_id, correlation_id, category);

-- ── operations ───────────────────────────────────────────────────────────────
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
);

CREATE INDEX IF NOT EXISTS idx_operations_tenant_status
    ON operations (tenant_id, status)
    WHERE status = 'unknown';

-- ── outbox ───────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS outbox (
    id               UUID         PRIMARY KEY,
    topic            VARCHAR(256) NOT NULL,
    payload          BYTEA        NOT NULL,
    idempotency_key  TEXT         NOT NULL,
    tenant_id        VARCHAR(128) NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL,
    delivered_at     TIMESTAMPTZ  NULL,
    attempt_count    INTEGER      NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    lease_owner      TEXT         NULL,
    lease_token      UUID         NULL,
    lease_expires_at TIMESTAMPTZ  NULL,
    last_error       TEXT         NULL,
    failed_at        TIMESTAMPTZ  NULL,
    failure_reason   TEXT         NULL,
    UNIQUE (idempotency_key)
);

ALTER TABLE outbox ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_owner TEXT NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_token UUID NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_error TEXT NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS failed_at TIMESTAMPTZ NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS failure_reason TEXT NULL;

CREATE INDEX IF NOT EXISTS idx_outbox_claimable
    ON outbox (next_attempt_at, created_at)
    WHERE delivered_at IS NULL AND failed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_outbox_lease_expiry
    ON outbox (lease_expires_at)
    WHERE delivered_at IS NULL AND failed_at IS NULL AND lease_expires_at IS NOT NULL;

-- ── task_leases ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS task_leases (
    task_id        TEXT         PRIMARY KEY,
    worker_id      TEXT         NOT NULL,
    fencing_token  BIGINT       NOT NULL DEFAULT 1,
    acquired_at    TIMESTAMPTZ  NOT NULL,
    expires_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_leases_expires_at
    ON task_leases (expires_at);

-- ── executions（工具执行生命周期，0025）─────────────────────────────────────
CREATE TABLE IF NOT EXISTS executions (
    id              UUID         PRIMARY KEY,
    tenant_id       VARCHAR(128) NOT NULL,
    user_id         VARCHAR(256) NULL,
    task_id         UUID         NOT NULL,
    run_id          UUID         NULL,
    step_id         TEXT         NULL,
    tool_call_id    TEXT         NOT NULL,
    operation_id    TEXT         NOT NULL,
    tool_name       VARCHAR(256) NOT NULL,
    mode            VARCHAR(16)  NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'queued',
    worker_id       TEXT         NULL,
    fencing_token   BIGINT       NOT NULL DEFAULT 0,
    attempt         INTEGER      NOT NULL DEFAULT 0,
    max_attempts    INTEGER      NOT NULL DEFAULT 3,
    timeout_seconds INTEGER      NULL CHECK (timeout_seconds IS NULL OR (timeout_seconds >= 1 AND timeout_seconds <= 3600)),
    idempotency_key TEXT         NOT NULL,
    external_ref    TEXT         NULL,
    result_ref      TEXT         NULL,
    result          JSONB        NULL,
    progress        JSONB        NOT NULL DEFAULT '{}',
    error           TEXT         NULL,
    created_at      TIMESTAMPTZ  NOT NULL,
    started_at      TIMESTAMPTZ  NULL,
    heartbeat_at    TIMESTAMPTZ  NULL,
    finished_at     TIMESTAMPTZ  NULL,
    UNIQUE (tenant_id, idempotency_key),
    UNIQUE (tenant_id, task_id, tool_call_id)
);

CREATE INDEX IF NOT EXISTS idx_executions_pending_task
    ON executions (tenant_id, task_id)
    WHERE status IN ('queued', 'running', 'cancel_requested');

CREATE INDEX IF NOT EXISTS idx_executions_stale
    ON executions (heartbeat_at)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_executions_queued
    ON executions (created_at)
    WHERE status = 'queued';

-- ── execution_leases（Execution 执行租约，独立于 task_leases）───────────────
-- Worker 控制面，不加 RLS；tenant_id 用于审计与多库路由定位。
CREATE TABLE IF NOT EXISTS execution_leases (
    execution_id   UUID         PRIMARY KEY,
    tenant_id      VARCHAR(128) NOT NULL,
    worker_id      TEXT         NOT NULL,
    fencing_token  BIGINT       NOT NULL DEFAULT 1,
    acquired_at    TIMESTAMPTZ  NOT NULL,
    expires_at     TIMESTAMPTZ  NOT NULL,
    renewed_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_execution_leases_expires_at
    ON execution_leases (expires_at);

-- ── tool_registry ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS tool_registry (
    id               UUID         PRIMARY KEY,
    tenant_id        VARCHAR(128) NOT NULL,
    name             VARCHAR(256) NOT NULL,
    display_name     VARCHAR(256) NOT NULL,
    description      TEXT         NOT NULL DEFAULT '',
    version          VARCHAR(64)  NOT NULL,
    status           VARCHAR(32)  NOT NULL DEFAULT 'draft',
    origin           VARCHAR(32)  NOT NULL DEFAULT 'external',
    risk_level       VARCHAR(32)  NOT NULL DEFAULT 'low',
    input_schema     JSONB        NOT NULL DEFAULT '{}',
    output_schema    JSONB        NOT NULL DEFAULT '{}',
    schema_version   VARCHAR(64)  NOT NULL DEFAULT '1.0.0',
    runtime_endpoint TEXT         NOT NULL DEFAULT '',
    metadata         JSONB        NOT NULL DEFAULT '{}',
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL,
    UNIQUE (tenant_id, name, version),
    CONSTRAINT tool_registry_origin_check CHECK (origin IN ('builtin', 'external'))
);

-- 执行策略（0025）：决定工具走内联同步还是持久化 Execution 生命周期。
-- 存量工具默认 inline + async，旧代码不读这些列，行为不变。
ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS execution_policy VARCHAR(16)
    NOT NULL DEFAULT 'inline' CHECK (execution_policy IN ('inline', 'durable'));
ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS execution_mode VARCHAR(16)
    NOT NULL DEFAULT 'async' CHECK (execution_mode IN ('async', 'thread', 'process', 'remote'));
ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS timeout_seconds INTEGER NULL
    CHECK (timeout_seconds IS NULL OR (timeout_seconds >= 1 AND timeout_seconds <= 3600));

CREATE INDEX IF NOT EXISTS idx_tool_registry_tenant_status
    ON tool_registry (tenant_id, status);

CREATE INDEX IF NOT EXISTS idx_tool_registry_tenant_origin_status
    ON tool_registry (tenant_id, origin, status);

-- ── tool_tenant_overrides（租户级下线覆盖）───────────────────────────────────
-- 内置工具的行属 __platform__、被所有租户共享，直接改它的 status 会波及全场，
-- 且启用 RLS 后租户也无权写。租户的下线决定因此单独落在这张表：命中即下线。
CREATE TABLE IF NOT EXISTS tool_tenant_overrides (
    tenant_id  VARCHAR(128) NOT NULL,
    tool_id    UUID         NOT NULL REFERENCES tool_registry (id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, tool_id),
    CONSTRAINT tool_tenant_overrides_tenant_check CHECK (tenant_id <> '__platform__')
);

CREATE INDEX IF NOT EXISTS idx_tool_tenant_overrides_tool
    ON tool_tenant_overrides (tool_id);

-- ── os_tool_grant_audit（工具范围变更审计，append-only）─────────────────────
CREATE TABLE IF NOT EXISTS os_tool_grant_audit (
    id         BIGSERIAL    PRIMARY KEY,
    tenant_id  VARCHAR(128) NOT NULL,
    tool_name  VARCHAR(256) NOT NULL,
    user_id    VARCHAR(256) NOT NULL DEFAULT '',
    action     VARCHAR(16)  NOT NULL,
    old_value  JSONB        NULL,
    new_value  JSONB        NULL,
    actor      VARCHAR(256) NOT NULL DEFAULT '',
    reason     TEXT         NOT NULL DEFAULT '',
    changed_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT os_tool_grant_audit_action_check
        CHECK (action IN ('grant', 'revoke', 'visibility', 'dept_scope', 'role_scope'))
);

CREATE INDEX IF NOT EXISTS idx_os_tool_grant_audit_tenant_tool
    ON os_tool_grant_audit (tenant_id, tool_name, changed_at DESC);

-- ── plugins ───────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS plugins (
    id             UUID         PRIMARY KEY,
    tenant_id      VARCHAR(128) NOT NULL,
    manifest_name  VARCHAR(256) NOT NULL,
    display_name   VARCHAR(256) NOT NULL,
    version        VARCHAR(64)  NOT NULL,
    description    TEXT         NOT NULL DEFAULT '',
    tools          TEXT[]       NOT NULL DEFAULT '{}',
    tool_definitions JSONB     NOT NULL DEFAULT '[]',
    required_permissions TEXT[] NOT NULL DEFAULT '{}',
    entry_endpoint TEXT         NOT NULL DEFAULT '',
    manifest_hash  VARCHAR(128) NOT NULL,
    status         VARCHAR(32)  NOT NULL DEFAULT 'pending_review',
    signed_by      VARCHAR(256) NULL,
    metadata       JSONB        NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL,
    UNIQUE (tenant_id, manifest_name, version)
);

CREATE INDEX IF NOT EXISTS idx_plugins_tenant_status
    ON plugins (tenant_id, status);

-- ── skills ────────────────────────────────────────────────────────────────────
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
    content_hash VARCHAR(128) NOT NULL DEFAULT '',
    source       VARCHAR(32)  NOT NULL DEFAULT 'upload',
    created_by   VARCHAR(256),
    created_at   TIMESTAMPTZ  NOT NULL,
    updated_at   TIMESTAMPTZ  NOT NULL,
    UNIQUE (tenant_id, name, version)
);

CREATE INDEX IF NOT EXISTS idx_skills_tenant_status
    ON skills (tenant_id, status);

-- ── skill_resources ──────────────────────────────────────────────────────────
-- Skill 的附属文本资源（references / assets）。正文在 skills.instructions，
-- 资源按 (skill_id, path) 引用；迁移见 0024_skill_management.sql。
CREATE TABLE IF NOT EXISTS skill_resources (
    id           UUID         PRIMARY KEY,
    skill_id     UUID         NOT NULL REFERENCES skills(id) ON DELETE CASCADE,
    tenant_id    VARCHAR(128) NOT NULL,
    path         TEXT         NOT NULL,
    content      TEXT         NOT NULL,
    content_hash VARCHAR(128) NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    UNIQUE (skill_id, path)
);

CREATE INDEX IF NOT EXISTS idx_skill_resources_tenant
    ON skill_resources (tenant_id, skill_id);


-- ── agent_settings ───────────────────────────────────────────────────────────
-- 平台可变设置：tenant_id='*' 为全局默认，真实租户行为覆盖；version 供乐观并发。
-- 附件的类型清单属于代码内 Catalog，不进本表；本表只存可运行期修改的开关与阈值。
-- 增量迁移见 migrations/versions/0005_create_agent_settings.sql。
CREATE TABLE IF NOT EXISTS agent_settings (
    tenant_id  VARCHAR(128) NOT NULL,
    key        VARCHAR(256) NOT NULL,
    value      JSONB        NOT NULL,
    version    BIGINT       NOT NULL DEFAULT 1,
    updated_by VARCHAR(256) NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, key)
);

-- ── agent_settings_audit ─────────────────────────────────────────────────────
-- 设置变更审计：append-only，记录前后值与操作者。
CREATE TABLE IF NOT EXISTS agent_settings_audit (
    id         BIGSERIAL    PRIMARY KEY,
    tenant_id  VARCHAR(128) NOT NULL,
    key        VARCHAR(256) NOT NULL,
    old_value  JSONB        NULL,
    new_value  JSONB        NOT NULL,
    actor      VARCHAR(256) NOT NULL DEFAULT '',
    version    BIGINT       NOT NULL DEFAULT 1,
    changed_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_settings_audit_tenant_key
    ON agent_settings_audit (tenant_id, key, changed_at DESC);

-- ── schema_migrations 版本表 ────────────────────────────────────────────────
-- 由 scripts/migrate.py 管理。本脚本只建表、不写版本行：建完库后执行
-- `python scripts/migrate.py baseline`（默认 latest）把全部已知版本记为已应用。
CREATE TABLE IF NOT EXISTS schema_migrations (
    version     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ── RLS（行级安全）─────────────────────────────────────────────────────────
-- 全表多租户隔离：策略 fail-closed（app.tenant_id 未设置 → 查不到任何行）。
-- app.tenant_id 由 PostgresUnitOfWork 在每个事务开始时注入（set_config ... true）。
-- 超级用户与 BYPASSRLS 角色不受约束：Worker 全局扫描走控制通道。
-- 全表 RLS（行级安全）策略：fail-closed 多租户隔离。
-- 由 0007 迁移引入；schema.sql 末尾同样包含，保证新库冷启动即带 RLS。

-- 19 张含 tenant_id 的业务表启用 RLS。
ALTER TABLE agent_runs          ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_steps         ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions            ENABLE ROW LEVEL SECURITY;
ALTER TABLE tasks               ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_events        ENABLE ROW LEVEL SECURITY;
ALTER TABLE approvals           ENABLE ROW LEVEL SECURITY;
ALTER TABLE artifacts           ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_records       ENABLE ROW LEVEL SECURITY;
ALTER TABLE operations          ENABLE ROW LEVEL SECURITY;
ALTER TABLE outbox              ENABLE ROW LEVEL SECURITY;
ALTER TABLE executions          ENABLE ROW LEVEL SECURITY;
ALTER TABLE tool_registry       ENABLE ROW LEVEL SECURITY;
ALTER TABLE tool_tenant_overrides ENABLE ROW LEVEL SECURITY;
ALTER TABLE os_tool_grant_audit ENABLE ROW LEVEL SECURITY;
ALTER TABLE plugins             ENABLE ROW LEVEL SECURITY;
ALTER TABLE skills              ENABLE ROW LEVEL SECURITY;
ALTER TABLE skill_resources     ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_settings      ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_settings_audit ENABLE ROW LEVEL SECURITY;

-- 普通表：只允许本租户行（读 USING + 写 WITH CHECK）。
-- current_setting(..., true) 在未设置时返回 NULL，比较恒为假：fail-closed。
DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'agent_runs','agent_steps','sessions','tasks','agent_events',
        'approvals','artifacts','usage_records','operations','outbox',
        'executions',
        'agent_settings_audit','tool_tenant_overrides',
        'os_tool_grant_audit'
    ]
    LOOP
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = current_setting(''app.tenant_id'', true)) WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))',
            t
        );
    END LOOP;
END
$$;

-- tool_registry / plugins / skills：__platform__ 内置行对所有租户可读。
DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['tool_registry','plugins','skills','skill_resources']
    LOOP
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = current_setting(''app.tenant_id'', true) OR tenant_id = ''__platform__'') WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))',
            t
        );
    END LOOP;
END
$$;

-- agent_settings：全局默认行 '*' 对本租户可读；写仍限本租户。
DROP POLICY IF EXISTS tenant_isolation ON agent_settings;
CREATE POLICY tenant_isolation ON agent_settings
    USING (tenant_id = current_setting('app.tenant_id', true) OR tenant_id = '*')
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- tenants（无 tenant_id）不加 RLS。task_leases / execution_leases 均为 Worker
-- 控制面（租约操作不走 UoW 事务，不注入 app.tenant_id），不加 RLS；
-- execution_leases 的 tenant_id 列仅用于审计与多库路由定位。


-- ── agent_event_navigation（Event Chain 导航投影，含 RLS）────────────────────
\i src/agentos/infrastructure/postgres/sql/event_navigation_schema.sql

-- ── agent_event_chunks（Event Chunk Chain，含 RLS）──────────────────────────
\i src/agentos/infrastructure/postgres/sql/event_chunks_schema.sql

-- ── long_term_memories（跨会话长期记忆，含 RLS）──────────────────────────────
\i src/agentos/infrastructure/postgres/sql/memories_schema.sql

-- ── subagent_delegations（Sub-Agent 委派调用树，含 RLS）──────────────────────
\i src/agentos/infrastructure/postgres/sql/subagents_schema.sql

-- ── tenant_credentials & sandbox_execution_audits（加密沙箱凭证与审计，含 RLS）
\i src/agentos/infrastructure/postgres/sql/sandbox_schema.sql

-- ── usage_idempotency_keys（计费幂等锁，不分区）──────────────────────────────
\i src/agentos/infrastructure/postgres/sql/usage_idempotency_keys.sql

-- ── 分区预建（当月 + 未来 2 月）──────────────────────────────────────────────
\i src/agentos/infrastructure/postgres/sql/partition_ensure.sql
