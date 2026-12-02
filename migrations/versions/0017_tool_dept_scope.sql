-- 0017：工具的数据可见范围（部门）
-- 与若依的 sys_role_dept 同构：工具可以限定只在哪些部门可用。
-- 不给某工具配置任何行 = 不限定部门（沿用原来的行为，存量数据不受影响）。
-- 判定落在 grant_authorized_names.sql 一处，注入、会话、运行时三道闸同时生效。
CREATE TABLE IF NOT EXISTS os_tool_dept_scope (
    tenant_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(256) NOT NULL,
    dept_id   VARCHAR(64)  NOT NULL,
    PRIMARY KEY (tenant_id, tool_name, dept_id),
    CONSTRAINT os_tool_dept_scope_tenant_check CHECK (tenant_id <> '__platform__')
);

CREATE INDEX IF NOT EXISTS idx_os_tool_dept_scope_dept
    ON os_tool_dept_scope (tenant_id, dept_id);

ALTER TABLE os_tool_dept_scope ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON os_tool_dept_scope;
CREATE POLICY tenant_isolation ON os_tool_dept_scope
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
