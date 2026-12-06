-- 列出 RUNNING / CANCEL_REQUESTED 且心跳早于 before 的执行
-- （Execution Recovery 扫描候选）。
-- cancel_requested 同样要扫描：Worker 死亡后取消请求无人确认，
-- 不收敛会让 Execution 永久停在取消中、Task 永久 waiting_execution。
-- 参数：$1=before, $2=limit
SELECT id, tenant_id, user_id, task_id, run_id, step_id,
       tool_call_id, operation_id, tool_name, mode, status,
       worker_id, fencing_token, attempt, max_attempts, timeout_seconds,
       idempotency_key, external_ref, result_ref, result, progress, error,
       created_at, started_at, heartbeat_at, finished_at
FROM executions
WHERE status IN ('running', 'cancel_requested')
  AND heartbeat_at < $1
ORDER BY heartbeat_at ASC, id ASC
LIMIT $2;
