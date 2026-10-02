-- 按租户和 ID 查询 Task
-- 参数：$1=task_id, $2=tenant_id
SELECT id, tenant_id, session_id, agent_run_id, status,
       input_message, output_message, error_message,
       lease_id, metadata, created_at, updated_at, finished_at
FROM tasks
WHERE id = $1
  AND tenant_id = $2;
