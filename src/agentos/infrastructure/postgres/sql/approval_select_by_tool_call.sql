-- 按工具调用查询最近的审批单（任意状态）。
-- 审批闸按 (task, tool_call) 裁决：有 APPROVED 放行、PENDING 再次挂起、
-- REJECTED/EXPIRED 直接拒绝；同 (task, tool_call) 可能有多条（历史上
-- 被拒过又重试的场景），取最新一条。
-- 参数：$1=tenant_id, $2=task_id, $3=tool_call_id
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE tenant_id = $1
  AND task_id = $2
  AND tool_call_id = $3
ORDER BY created_at DESC
LIMIT 1;
