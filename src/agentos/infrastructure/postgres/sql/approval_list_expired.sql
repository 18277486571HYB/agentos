-- 列出租户内已过截止时间仍 PENDING 的审批单（sweeper 过期驱动用）。
-- RLS 已按 tenant_id 隔离，这里 $1 是双保险。
-- 参数：$1=tenant_id, $2=before（TIMESTAMPTZ，通常为 now()）
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE tenant_id = $1
  AND status = 'pending'
  AND expires_at < $2
ORDER BY expires_at ASC;
