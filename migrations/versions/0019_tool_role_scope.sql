-- 0019：工具的角色范围（按角色限定可用工具）
-- 与 chat-auth 对齐：角色按应用隔离，这里存的是 role_code 而不是角色主键。
-- 不配置任何行 = 不限定角色（沿用原来的行为，存量数据不受影响）。
-- 与 os_tool_dept_scope 是并行的两道限制：角色范围限定「谁」，部门范围限定「在哪些部门」。
CREATE TABLE IF NOT EXISTS os_tool_role_scope (
    tenant_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(256) NOT NULL,
    role_code VARCHAR(128) NOT NULL,
    PRIMARY KEY (tenant_id, tool_name, role_code),
    CONSTRAINT os_tool_role_scope_tenant_check CHECK (tenant_id <> '__platform__')
);

CREATE INDEX IF NOT EXISTS idx_os_tool_role_scope_role
    ON os_tool_role_scope (tenant_id, role_code);

ALTER TABLE os_tool_role_scope ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON os_tool_role_scope;
CREATE POLICY tenant_isolation ON os_tool_role_scope
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
