-- 列出任务仍在等待真实结果的执行（Completion Handler 判断批次是否全部完成）。
-- 等待集合 = queued / running / cancel_requested（cancel_requested 尚未确认停止）。
-- 参数：$1=tenant_id, $2=task_id
SELECT id, tenant_id, user_id, task_id, run_id, step_id,
       tool_call_id, operation_id, tool_name, mode, status,
       worker_id, fencing_token, attempt, max_attempts, timeout_seconds,
       idempotency_key, external_ref, result_ref, result, progress, error,
       created_at, started_at, heartbeat_at, finished_at
FROM executions
WHERE tenant_id = $1
  AND task_id = $2::uuid
  AND status IN ('queued', 'running', 'cancel_requested');
