-- subagent_delegations：主从 Agent 委派与调用树表。
--
-- 职责：
-- 1. 支撑一期 One-Shot 并行委派（agent.delegate）与二期 Continuable 异步子会话
--    （agent.spawn / agent.wait / agent.send_message / agent.cancel）。
-- 2. 通过 root_task_id / parent_task_id / parent_session_id / spawn_depth 构建完整调用树。
-- 3. 同一 (tenant_id, parent_task_id, parent_tool_call_id) 唯一索引兜底，保证挂起恢复后
--    重放同一工具调用幂等读取已有记录而非重复派生子 Task。
-- 4. RLS：本租户读写（fail-closed）。

CREATE TABLE IF NOT EXISTS subagent_delegations (
    id                  UUID         PRIMARY KEY,
    tenant_id           VARCHAR(128) NOT NULL,
    root_task_id        UUID         NOT NULL,
    root_session_id     UUID         NOT NULL,
    parent_task_id      UUID         NOT NULL,
    parent_session_id   UUID         NOT NULL,
    parent_tool_call_id VARCHAR(256) NOT NULL,
    child_session_id    UUID         NOT NULL,
    child_task_id       UUID         NOT NULL,
    mode                VARCHAR(16)  NOT NULL,
    context_mode        VARCHAR(16)  NOT NULL,
    role                VARCHAR(128) NOT NULL,
    prompt              TEXT         NOT NULL,
    model_tier          VARCHAR(16)  NOT NULL DEFAULT 'inherit',
    resolved_model      VARCHAR(128) NOT NULL DEFAULT '',
    spawn_depth         INTEGER      NOT NULL,
    status              VARCHAR(32)  NOT NULL DEFAULT 'running',
    awaiting_parent     BOOLEAN      NOT NULL DEFAULT FALSE,
    wait_mode           VARCHAR(16)  NOT NULL DEFAULT 'all',
    wait_group_id       VARCHAR(256) NULL,
    result_summary      TEXT         NULL,
    turn_count          INTEGER      NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NOT NULL,
    finished_at         TIMESTAMPTZ  NULL,
    UNIQUE (tenant_id, parent_task_id, parent_tool_call_id),
    CHECK (mode IN ('delegate', 'spawn')),
    CHECK (context_mode IN ('fresh', 'fork')),
    CHECK (model_tier IN ('inherit', 'fast', 'strong')),
    CHECK (wait_mode IN ('all', 'any')),
    CHECK (status IN ('running', 'completed', 'failed', 'cancelled', 'closed')),
    CHECK (spawn_depth >= 1),
    CHECK (turn_count >= 1)
);

CREATE INDEX IF NOT EXISTS idx_subagent_child_task
    ON subagent_delegations (tenant_id, child_task_id);

CREATE INDEX IF NOT EXISTS idx_subagent_parent_task_awaiting
    ON subagent_delegations (tenant_id, parent_task_id, awaiting_parent, status);

CREATE INDEX IF NOT EXISTS idx_subagent_parent_session
    ON subagent_delegations (tenant_id, parent_session_id, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_subagent_root_task
    ON subagent_delegations (tenant_id, root_task_id, created_at ASC);

ALTER TABLE subagent_delegations ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    EXECUTE 'DROP POLICY IF EXISTS tenant_isolation ON subagent_delegations';
    EXECUTE 'CREATE POLICY tenant_isolation ON subagent_delegations '
            'USING (tenant_id = current_setting(''app.tenant_id'', true)) '
            'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))';
END
$$;
