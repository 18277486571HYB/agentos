-- 列出 Task 下状态为 PENDING 的 Approval（等待人工决策）
-- 参数：$1=task_id, $2=tenant_id
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE task_id = $1
  AND tenant_id = $2
  AND status = 'pending'
ORDER BY created_at ASC;
