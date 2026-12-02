-- 0021：审计动作枚举与代码对齐
-- 删除 os_tool_grants 后，契约只剩两种新动作：dept_scope / role_scope。
-- 但审计是 append-only 的历史，旧行里还留着 grant / revoke / visibility，
-- 因此约束取并集：历史三种 + 现行两种。只收紧到新值会让存量库的迁移直接失败。
ALTER TABLE os_tool_grant_audit DROP CONSTRAINT IF EXISTS os_tool_grant_audit_action_check;

ALTER TABLE os_tool_grant_audit
    ADD CONSTRAINT os_tool_grant_audit_action_check
    CHECK (action IN ('grant', 'revoke', 'visibility', 'dept_scope', 'role_scope'));
