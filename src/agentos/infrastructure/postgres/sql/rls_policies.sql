-- 全表 RLS（行级安全）策略：fail-closed 多租户隔离。
-- 由 0007 迁移引入；schema.sql 末尾同样包含，保证新库冷启动即带 RLS。

-- 15 张含 tenant_id 的业务表启用 RLS。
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
ALTER TABLE tool_registry       ENABLE ROW LEVEL SECURITY;
ALTER TABLE plugins             ENABLE ROW LEVEL SECURITY;
ALTER TABLE skills              ENABLE ROW LEVEL SECURITY;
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
        'agent_settings_audit'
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
    FOREACH t IN ARRAY ARRAY['tool_registry','plugins','skills']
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

-- tenants（无 tenant_id）与 task_leases（Worker 控制面）不加 RLS。
