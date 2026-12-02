-- 0022：审计约束保留历史取值
-- 审计是 append-only 的历史记录，旧行里还留着 grant / revoke / visibility。
-- 契约只约束「新写入」，不能反过来让历史行违反约束——那会让迁移在存量库上失败。
-- 因此约束取并集：历史三种 + 现行两种。
ALTER TABLE os_tool_grant_audit DROP CONSTRAINT IF EXISTS os_tool_grant_audit_action_check;

ALTER TABLE os_tool_grant_audit
    ADD CONSTRAINT os_tool_grant_audit_action_check
    CHECK (action IN ('grant', 'revoke', 'visibility', 'dept_scope', 'role_scope'));
