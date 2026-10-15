-- 0008：agent_events / usage_records 按月分区 + 计费幂等键表。
--
-- 内容：
-- 1. usage_idempotency_keys：全局幂等锁表（不分区，原因见 sql 文件头）。
-- 2. agent_events、usage_records 从普通表转为 PARTITION BY RANGE (occurred_at) 月分区：
--    建新分区表 → 复制存量 → DROP 旧表 → 改名，全程单事务。
-- 3. 约束调整（PG 分区表唯一约束必须含分区键）：
--    - agent_events: PK (id, occurred_at)；UNIQUE(session_id, sequence) 改为
--      (session_id, sequence, occurred_at)——并发防乱序的主防线是 sessions 行锁
--      （EventStore.append 语义不变），该唯一约束仅作兜底。
--    - usage_records: PK (id, occurred_at)；全局唯一索引
--      (tenant_id, correlation_id, category) 移除，幂等由键表接管；
--      新增普通索引同名同列（对账 NOT EXISTS 查询用）。
--
-- 兼容性：
-- - 存量数据完整复制（SELECT 全列）。
-- - 历史分区按存量 min(occurred_at) 起建至当月；无数据时只建当月分区。
-- - RLS：旧表策略随 DROP 消失，新表由末尾 \i 重建（策略 SQL 幂等）。
--
-- 回滚：无自动回滚（表结构重组不可逆）；恢复点 = 执行前备份。
--
-- forward-fix：追加 0009+，不得就地修改本文件。

\i src/agentos/infrastructure/postgres/sql/usage_idempotency_keys.sql

-- ── agent_events 转分区 ──────────────────────────────────────────────

CREATE TABLE agent_events_partitioned (
    id              UUID         NOT NULL,
    tenant_id       VARCHAR(128) NOT NULL,
    session_id      UUID         NOT NULL,
    task_id         UUID,
    event_type      VARCHAR(64)  NOT NULL,
    payload         JSONB        NOT NULL DEFAULT '{}',
    schema_version  INT          NOT NULL DEFAULT 1,
    sequence        BIGINT,
    step_index      INT,
    correlation_id  VARCHAR(256),
    occurred_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

-- 历史分区：从存量最早月份到当月（含）逐月建。
DO $$
DECLARE
    first_month DATE;
    cur DATE;
    suffix TEXT;
BEGIN
    SELECT date_trunc('month', MIN(occurred_at))::date INTO first_month FROM agent_events;
    IF first_month IS NULL THEN
        first_month := date_trunc('month', now())::date;
    END IF;
    cur := first_month;
    WHILE cur <= date_trunc('month', now())::date LOOP
        suffix := to_char(cur, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS agent_events_%s PARTITION OF agent_events_partitioned FOR VALUES FROM (%L) TO (%L)',
            suffix, cur, cur + INTERVAL '1 month'
        );
        cur := (cur + INTERVAL '1 month')::date;
    END LOOP;
END
$$;

INSERT INTO agent_events_partitioned
    (id, tenant_id, session_id, task_id, event_type, payload, schema_version,
     sequence, step_index, correlation_id, occurred_at)
SELECT id, tenant_id, session_id, task_id, event_type, payload, schema_version,
       sequence, step_index, correlation_id, occurred_at
FROM agent_events;

DROP TABLE agent_events;
ALTER TABLE agent_events_partitioned RENAME TO agent_events;

CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_events_session_seq
    ON agent_events (session_id, sequence, occurred_at);
CREATE INDEX IF NOT EXISTS idx_agent_events_tenant_session
    ON agent_events (tenant_id, session_id, sequence);
CREATE INDEX IF NOT EXISTS idx_agent_events_tenant_occurred
    ON agent_events (tenant_id, occurred_at);

-- ── usage_records 转分区 ─────────────────────────────────────────────

CREATE TABLE usage_records_partitioned (
    id                   UUID          NOT NULL,
    tenant_id            VARCHAR(128)  NOT NULL,
    agent_id             VARCHAR(128)  NOT NULL,
    session_id           UUID,
    task_id              UUID,
    run_id               UUID,
    category             VARCHAR(64)   NOT NULL,
    quantity             BIGINT        NOT NULL,
    model_id             VARCHAR(128),
    unit_cost_micro_usd  BIGINT        NOT NULL DEFAULT 0,
    correlation_id       VARCHAR(256),
    metadata             JSONB         NOT NULL DEFAULT '{}',
    occurred_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

DO $$
DECLARE
    first_month DATE;
    cur DATE;
    suffix TEXT;
BEGIN
    SELECT date_trunc('month', MIN(occurred_at))::date INTO first_month FROM usage_records;
    IF first_month IS NULL THEN
        first_month := date_trunc('month', now())::date;
    END IF;
    cur := first_month;
    WHILE cur <= date_trunc('month', now())::date LOOP
        suffix := to_char(cur, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS usage_records_%s PARTITION OF usage_records_partitioned FOR VALUES FROM (%L) TO (%L)',
            suffix, cur, cur + INTERVAL '1 month'
        );
        cur := (cur + INTERVAL '1 month')::date;
    END LOOP;
END
$$;

INSERT INTO usage_records_partitioned
    (id, tenant_id, agent_id, session_id, task_id, run_id, category, quantity,
     model_id, unit_cost_micro_usd, correlation_id, metadata, occurred_at)
SELECT id, tenant_id, agent_id, session_id, task_id, run_id, category, quantity,
       model_id, unit_cost_micro_usd, correlation_id, metadata, occurred_at
FROM usage_records;

DROP TABLE usage_records;
ALTER TABLE usage_records_partitioned RENAME TO usage_records;

-- 幂等改由键表接管；对账查询仍需要该列组合的普通索引。
CREATE INDEX IF NOT EXISTS idx_usage_records_tenant_correlation_category
    ON usage_records (tenant_id, correlation_id, category);
CREATE INDEX IF NOT EXISTS idx_usage_records_tenant_occurred
    ON usage_records (tenant_id, occurred_at);

-- ── 未来分区预建（当月 + 2 月）───────────────────────────────────────

\i src/agentos/infrastructure/postgres/sql/partition_ensure.sql

-- ── RLS 策略重建（随旧表 DROP 消失）─────────────────────────────────

\i src/agentos/infrastructure/postgres/sql/rls_policies.sql
