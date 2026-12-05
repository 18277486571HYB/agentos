-- 按 id 查询执行记录（RLS 限定本租户）。
-- 参数：$1=execution_id, $2=tenant_id
SELECT id, tenant_id, user_id, task_id, run_id, step_id,
       tool_call_id, operation_id, tool_name, mode, status,
       worker_id, fencing_token, attempt, max_attempts, timeout_seconds,
       idempotency_key, external_ref, result_ref, result, progress, error,
       created_at, started_at, heartbeat_at, finished_at
FROM executions
WHERE id = $1::uuid
  AND tenant_id = $2;
