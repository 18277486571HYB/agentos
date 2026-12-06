-- 0025：Execution 执行运行时（持久化执行架构改造，阶段一）。
--
-- 职责：
-- 1. 新建 executions：一次具体工具调用的独立执行生命周期
--    （排队 / 租约 / 取消 / 超时 / 恢复）。与 Operation（副作用幂等账本）
--    职责分离：Execution 管执行生命周期，Operation 管副作用结果。
--    幂等：UNIQUE(tenant_id, idempotency_key) 兜底并发提交；
--    UNIQUE(tenant_id, task_id, tool_call_id) 保证同一工具调用至多一行，
--    恢复时据此精确找回原执行，不重新提交。
-- 2. 新建 execution_leases：Execution 的执行租约，独立于 task_leases
--    （保护对象不同：工具执行权 vs AgentRun 执行权），独立 fencing_token。
-- 3. tool_registry 加列：execution_policy（inline/durable）、
--    execution_mode（async/thread/process/remote）、timeout_seconds。
--    存量工具默认 inline + async，行为不变（旧代码不读这些列，兼容）。
-- 4. RLS：executions / execution_leases 与普通业务表同口径
--    （本租户读写，fail-closed）。
--
-- 回滚 / forward-fix：
-- - 两张新表 DROP 即回滚（无外部消费方时）；
-- - tool_registry 三列可保留不删（旧代码不读，默认值兼容）；
-- - 全部使用 IF NOT EXISTS / IF EXISTS，重复执行安全。

-- ── 1. executions ──────────────────────────────────────────────────────────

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

-- 完成判断：Completion Handler 判断「批次是否全部完成」。
CREATE INDEX IF NOT EXISTS idx_executions_pending_task
    ON executions (tenant_id, task_id)
    WHERE status IN ('queued', 'running', 'cancel_requested');

-- 恢复扫描：RUNNING 且心跳过期的候选。
CREATE INDEX IF NOT EXISTS idx_executions_stale
    ON executions (heartbeat_at)
    WHERE status = 'running';

-- 调度兜底：QUEUED 队列（dispatch 补发丢失消息时扫描）。
CREATE INDEX IF NOT EXISTS idx_executions_queued
    ON executions (created_at)
    WHERE status = 'queued';

-- ── 2. execution_leases ────────────────────────────────────────────────────
-- 不加 RLS：租约操作走裸池连接（不在 UoW 事务内），与 task_leases 同为
-- Worker 控制面。tenant_id 列保留用于审计与多库路由定位；行级隔离由
-- 「租约只按 execution_id 定位、execution 行受 RLS 保护」间接保证。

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

-- ── 3. tool_registry 执行策略列（向后兼容：默认 inline，存量行为不变）─────

ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS execution_policy VARCHAR(16)
    NOT NULL DEFAULT 'inline' CHECK (execution_policy IN ('inline', 'durable'));
ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS execution_mode VARCHAR(16)
    NOT NULL DEFAULT 'async' CHECK (execution_mode IN ('async', 'thread', 'process', 'remote'));
ALTER TABLE tool_registry ADD COLUMN IF NOT EXISTS timeout_seconds INTEGER NULL
    CHECK (timeout_seconds IS NULL OR (timeout_seconds >= 1 AND timeout_seconds <= 3600));

-- ── 4. RLS ─────────────────────────────────────────────────────────────────

ALTER TABLE executions ENABLE ROW LEVEL SECURITY;

DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['executions']
    LOOP
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', t);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I '
            'USING (tenant_id = current_setting(''app.tenant_id'', true)) '
            'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))',
            t
        );
    END LOOP;
END
$$;

-- execution_leases 不加 RLS（租约控制面与 task_leases 同口径）。
DROP POLICY IF EXISTS tenant_isolation ON execution_leases;
ALTER TABLE execution_leases DISABLE ROW LEVEL SECURITY;
