-- 跨租户列举已过截止时间仍 PENDING 的审批单（ApprovalExpirySweeper 用）。
-- 走 BYPASSRLS 的控制通道连接，不做 tenant 过滤——过期驱动是平台级运维
-- 行为，逐租户扇出（多库）由调用方负责。
-- 参数：$1=now（TIMESTAMPTZ）
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE status = 'pending'
  AND expires_at < $1
ORDER BY expires_at ASC
LIMIT 200;
