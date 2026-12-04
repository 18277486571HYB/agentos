-- 按租户和 ID 查询 Approval
-- 参数：$1=approval_id, $2=tenant_id
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE id = $1
  AND tenant_id = $2;
