-- agent_event_navigation：Event Chain 导航投影（原始事件的前后关系）。
--
-- 职责：
-- 1. 记录「哪些事件构成真实叙事链」以及链上相邻节点的前后指针。
--    agent_events 是 append-only 事实源，不回写 next 指针；链关系独立成表。
-- 2. 派生事件（CONTEXT_COMPACTED / USAGE_RECORDED / MODEL_STREAM_DELTA /
--    RETRY）不进入本表，因此相邻节点的 sequence 不要求连续。
-- 3. 由 PostgresAgentEventStore.append 在同一事务内维护：Session 行锁已保证
--    同一 Session 的追加串行，无需额外锁。
--
-- 说明：
-- - event_id 直接作为主键：一个事件在链中至多一个节点。
-- - 不建外键：agent_events 为月分区表，外键引用分区表受限；且导航投影
--   只做读取导航，不承担引用完整性。
-- - 纯租户数据，RLS 与普通业务表同口径（本租户读写，fail-closed）。
-- - 全部 IF NOT EXISTS，重复执行安全。

CREATE TABLE IF NOT EXISTS agent_event_navigation (
    tenant_id      VARCHAR(128) NOT NULL,
    session_id     UUID         NOT NULL,
    event_id       UUID         PRIMARY KEY,
    sequence       BIGINT       NOT NULL,
    prev_event_id  UUID         NULL,
    next_event_id  UUID         NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (session_id, sequence)
);

-- 链式读取：从锚点按 session 顺序前后遍历；也用于追加时找前驱节点。
CREATE INDEX IF NOT EXISTS idx_event_navigation_session_seq
    ON agent_event_navigation (tenant_id, session_id, sequence);

ALTER TABLE agent_event_navigation ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    EXECUTE 'DROP POLICY IF EXISTS tenant_isolation ON agent_event_navigation';
    EXECUTE 'CREATE POLICY tenant_isolation ON agent_event_navigation '
            'USING (tenant_id = current_setting(''app.tenant_id'', true)) '
            'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))';
END
$$;
