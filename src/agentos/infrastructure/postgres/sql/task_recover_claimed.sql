-- 仅按当前 recovery_generation CAS，将已领取 Task 重置为 PENDING。
-- 参数：$1=task_id, $2=tenant_id, $3=generation, $4=updated_at
UPDATE tasks
SET status = 'pending',
    lease_id = NULL,
    recovery_claimed_until = NULL,
    updated_at = $4
WHERE id = $1
  AND tenant_id = $2
  AND recovery_generation = $3
  AND status IN ('running', 'waiting', 'paused')
RETURNING id, tenant_id, session_id, agent_run_id, status,
          input_message, output_message, error_message,
          lease_id, metadata, created_at, updated_at, finished_at;
