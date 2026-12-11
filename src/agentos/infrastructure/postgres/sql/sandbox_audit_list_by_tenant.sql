-- 分页查询租户沙箱执行审计记录（按时间倒序）。
-- 参数：$1=tenant_id, $2=limit, $3=offset
SELECT id, tenant_id, user_id, session_id, task_id, execution_id,
       runtime_kind, credential_names, egress_hosts, attachment_count,
       redacted_count, exit_code, timed_out, shredded, duration_ms, created_at
FROM sandbox_execution_audits
WHERE tenant_id = $1
ORDER BY created_at DESC
LIMIT $2 OFFSET $3;
