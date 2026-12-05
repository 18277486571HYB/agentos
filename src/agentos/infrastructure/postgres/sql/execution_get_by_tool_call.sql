-- 按工具调用关联查询执行记录：Agent 恢复时据此找回原执行，
-- 不重新提交（SUCCEEDED 免重执行，RUNNING 继续挂起，UNKNOWN 禁止重试）。
-- 唯一约束 UNIQUE(tenant_id, task_id, tool_call_id) 保证同一调用至多一行。
-- 参数：$1=tenant_id, $2=task_id, $3=tool_call_id
SELECT id, tenant_id, user_id, task_id, run_id, step_id,
       tool_call_id, operation_id, tool_name, mode, status,
       worker_id, fencing_token, attempt, max_attempts, timeout_seconds,
       idempotency_key, external_ref, result_ref, result, progress, error,
       created_at, started_at, heartbeat_at, finished_at
FROM executions
WHERE tenant_id = $1
  AND task_id = $2::uuid
  AND tool_call_id = $3;
