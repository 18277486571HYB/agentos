-- 按任务列出全部执行记录（审计 / 恢复判断）。
-- 参数：$1=tenant_id, $2=task_id
SELECT id, tenant_id, user_id, task_id, run_id, step_id,
       tool_call_id, operation_id, tool_name, mode, status,
       worker_id, fencing_token, attempt, max_attempts, timeout_seconds,
       idempotency_key, external_ref, result_ref, result, progress, error,
       created_at, started_at, heartbeat_at, finished_at
FROM executions
WHERE tenant_id = $1
  AND task_id = $2::uuid
ORDER BY created_at ASC;
