-- 追加沙箱执行安全审计日志（append-only）。
-- 参数：$1=id, $2=tenant_id, $3=user_id, $4=session_id, $5=task_id, $6=execution_id,
--       $7=runtime_kind, $8=credential_names, $9=egress_hosts, $10=attachment_count,
--       $11=redacted_count, $12=exit_code, $13=timed_out, $14=shredded, $15=duration_ms, $16=created_at
INSERT INTO sandbox_execution_audits (
    id, tenant_id, user_id, session_id, task_id, execution_id,
    runtime_kind, credential_names, egress_hosts, attachment_count,
    redacted_count, exit_code, timed_out, shredded, duration_ms, created_at
)
VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10,
    $11, $12, $13, $14, $15, $16
);
