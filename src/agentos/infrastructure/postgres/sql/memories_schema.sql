-- long_term_memories：跨会话长期记忆表（租户与用户两级作用域）。
--
-- 职责：
-- 1. 在会话之外持久化用户偏好、业务事实、长期约束与项目上下文，
--    供后续新会话通过 memory.search 按需召回（Ephemeral 注入，不污染基础前缀）。
-- 2. scope='user' 归属具体 user_id，scope='tenant' 为租户全局共享规则（user_id=''）。
-- 3. 同一 (tenant_id, scope, user_id, memory_key) 在 active 状态下唯一，支持幂等覆盖更新。
-- 4. RLS：按 tenant_id 隔离（fail-closed）。

CREATE TABLE IF NOT EXISTS long_term_memories (
    id                UUID         PRIMARY KEY,
    tenant_id         VARCHAR(128) NOT NULL,
    scope             VARCHAR(16)  NOT NULL,
    user_id           VARCHAR(256) NOT NULL DEFAULT '',
    category          VARCHAR(32)  NOT NULL DEFAULT 'general',
    memory_key        VARCHAR(128) NULL,
    content           TEXT         NOT NULL,
    tags              TEXT[]       NOT NULL DEFAULT '{}',
    importance        INTEGER      NOT NULL DEFAULT 3,
    source_session_id UUID         NULL,
    status            VARCHAR(16)  NOT NULL DEFAULT 'active',
    created_at        TIMESTAMPTZ  NOT NULL,
    updated_at        TIMESTAMPTZ  NOT NULL,
    last_accessed_at  TIMESTAMPTZ  NULL,
    CHECK (scope IN ('user', 'tenant')),
    CHECK (category IN ('preference', 'fact', 'constraint', 'project', 'general')),
    CHECK (status IN ('active', 'deleted')),
    CHECK (importance >= 1 AND importance <= 5)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_long_term_memories_active_key
    ON long_term_memories (tenant_id, scope, user_id, memory_key)
    WHERE status = 'active' AND memory_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_long_term_memories_lookup
    ON long_term_memories (tenant_id, status, scope, user_id, importance DESC, updated_at DESC);

ALTER TABLE long_term_memories ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    EXECUTE 'DROP POLICY IF EXISTS tenant_isolation ON long_term_memories';
    EXECUTE 'CREATE POLICY tenant_isolation ON long_term_memories '
            'USING (tenant_id = current_setting(''app.tenant_id'', true)) '
            'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))';
END
$$;
